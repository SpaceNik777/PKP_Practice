package audit

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"os/exec"
	"slices"
	"strings"
	"testing"
	"time"

	"example.com/orderflow/internal/messaging"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// TestDeliveryAudit talks only to the disposable stack created by run.py.
func TestDeliveryAudit(t *testing.T) {
	if os.Getenv("PKP06_AUDIT_LIVE") != "1" {
		t.Skip("run via python audit/run.py")
	}
	ctx := t.Context()
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	check := func(ok bool, format string, args ...any) {
		t.Helper()
		if !ok {
			t.Fatalf(format, args...)
		}
	}
	start := func(env string) {
		t.Helper()
		exe := os.Getenv(env)
		check(exe != "", "unset %s", env)
		cmd := exec.CommandContext(ctx, exe)
		cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
		must(cmd.Start())
		t.Cleanup(func() {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
		})
	}
	const commands, events, group = "order.commands.v1", "order.events.v1", "order-command-v1"
	dsn, broker := os.Getenv("ORDERFLOW_PG_DSN"), os.Getenv("ORDERFLOW_KAFKA_BROKERS")
	check(dsn != "" && broker != "", "missing audit endpoints")
	check(os.Getenv("CRASH_AFTER_DB_COMMIT") != "1" && os.Getenv("FAIL_AFTER_PUBLISH") != "1", "fault flags must be off")
	pool, err := pgxpool.New(ctx, dsn)
	must(err)
	defer pool.Close()
	_, err = pool.Exec(ctx, "CREATE EXTENSION pg_stat_statements")
	must(err)
	client, err := kgo.NewClient(kgo.SeedBrokers(broker), kgo.RequiredAcks(kgo.AllISRAcks()))
	must(err)
	defer client.Close()
	setTopic := func(name, value string, op kmsg.IncrementalAlterConfigOp) {
		t.Helper()
		request := &kmsg.IncrementalAlterConfigsRequest{Resources: []kmsg.IncrementalAlterConfigsRequestResource{{
			ResourceType: kmsg.ConfigResourceTypeTopic, ResourceName: events,
			Configs: []kmsg.IncrementalAlterConfigsRequestResourceConfig{{Name: name, Value: &value, Op: op}},
		}}}
		if op == kmsg.IncrementalAlterConfigOpDelete {
			request.Resources[0].Configs[0].Value = nil
		}
		resp, err := request.RequestWith(ctx, client)
		must(err)
		check(len(resp.Resources) == 1, "unexpected AlterConfigs response: %+v", resp)
		must(kerr.ErrorForCode(resp.Resources[0].ErrorCode))
	}
	setTopic("message.timestamp.type", "LogAppendTime", kmsg.IncrementalAlterConfigOpSet)
	produce := func(id string, valid bool) *kgo.Record {
		t.Helper()
		value := []byte("{broken-json")
		if valid {
			payload, err := json.Marshal(messaging.CreateOrderPayload{Lines: []messaging.Line{{SKU: "ITEM-001", Quantity: 1, UnitCents: 12900}}})
			must(err)
			value, err = json.Marshal(messaging.Command{CommandID: "cmd-" + id, CommandType: messaging.CreateOrderCommand,
				CommandVersion: 1, AggregateID: id, RequestedAt: time.Now().UTC(), Payload: payload})
			must(err)
		}
		produceCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
		res := client.ProduceSync(produceCtx, &kgo.Record{Topic: commands, Key: []byte(id), Value: value})
		must(res.FirstErr())
		return res[0].Record
	}
	waitFor := func(description string, ready func() bool) {
		t.Helper()
		deadline := time.Now().Add(20 * time.Second)
		for {
			if ready() {
				return
			}
			check(time.Now().Before(deadline), "timeout waiting for %s", description)
			time.Sleep(20 * time.Millisecond)
		}
	}
	committed := func(record *kgo.Record) bool {
		request := &kmsg.OffsetFetchRequest{Group: group, Groups: []kmsg.OffsetFetchRequestGroup{{Group: group, MemberEpoch: -1}}}
		qctx, cancel := context.WithTimeout(ctx, 3*time.Second)
		defer cancel()
		resp, err := request.RequestWith(qctx, client)
		must(err)
		for _, g := range resp.Groups {
			if g.Group != group || g.ErrorCode != 0 {
				continue
			}
			for _, topic := range g.Topics {
				if topic.Topic != commands {
					continue
				}
				for _, p := range topic.Partitions {
					if p.Partition == record.Partition && p.ErrorCode == 0 {
						return p.Offset == record.Offset+1
					}
				}
			}
		}
		return false
	}
	type load struct {
		at            time.Time
		lsn           string
		claim, marked int64
		execMS        float64
	}
	snapshot := func() (s load) {
		must(pool.QueryRow(ctx, `SELECT pg_current_wal_insert_lsn()::text,
           coalesce(sum(calls) FILTER (WHERE query LIKE 'WITH candidates AS%'),0)::bigint,
           coalesce(sum(calls) FILTER (WHERE query LIKE 'UPDATE outbox_messages%SET published_at%'),0)::bigint,
           coalesce(sum(total_exec_time) FILTER (WHERE query LIKE 'WITH candidates AS%' OR query LIKE 'UPDATE outbox_messages%SET published_at%'),0)
           FROM pg_stat_statements WHERE dbid=(SELECT oid FROM pg_database WHERE datname=current_database())`).
			Scan(&s.lsn, &s.claim, &s.marked, &s.execMS))
		s.at = time.Now()
		return
	}
	loadReport := func(label string, a, b load) {
		var bytes int64
		must(pool.QueryRow(ctx, "SELECT pg_wal_lsn_diff($1::text::pg_lsn,$2::text::pg_lsn)::bigint", b.lsn, a.lsn).Scan(&bytes))
		seconds := b.at.Sub(a.at).Seconds()
		t.Logf("load %s elapsed_s=%.3f claim_calls=%d mark_calls=%d relay_sql_calls/s=%.2f relay_exec_ms=%.3f cluster_wal_lsn_bytes=%d (%.1f B/s)",
			label, seconds, b.claim-a.claim, b.marked-a.marked, float64(b.claim-a.claim+b.marked-a.marked)/seconds,
			b.execMS-a.execMS, bytes, float64(bytes)/seconds)
	}
	start("PKP06_AUDIT_WORKER")
	a := snapshot()
	time.Sleep(5 * time.Second)
	loadReport("idle_without_relay", a, snapshot())
	start("PKP06_AUDIT_RELAY")
	waitFor("relay polls", func() bool { return snapshot().claim > a.claim })
	a = snapshot()
	time.Sleep(5 * time.Second)
	loadReport("idle_with_relay", a, snapshot())

	type delivered struct {
		event     messaging.Event
		key       string
		partition int32
		offset    int64
		at        time.Time
	}
	seen := make(map[string]delivered)
	consumer, err := kgo.NewClient(kgo.SeedBrokers(broker), kgo.ConsumeTopics(events))
	must(err)
	defer consumer.Close()
	readEvents := func(want int) {
		t.Helper()
		rctx, cancel := context.WithTimeout(ctx, 20*time.Second)
		defer cancel()
		for len(seen) < want {
			fetches := consumer.PollFetches(rctx)
			must(fetches.Err())
			fetches.EachRecord(func(rec *kgo.Record) {
				var ev messaging.Event
				must(json.Unmarshal(rec.Value, &ev))
				check(rec.Attrs.TimestampType() == 1, "expected broker LogAppendTime")
				_, duplicate := seen[ev.AggregateID]
				check(!duplicate && ev.EventType == "order.created" && ev.CausationID == "cmd-"+ev.AggregateID &&
					string(rec.Key) == ev.AggregateID && ev.AggregateVersion == 1, "unexpected Kafka event: %+v", ev)
				seen[ev.AggregateID] = delivered{ev, string(rec.Key), rec.Partition, rec.Offset, rec.Timestamp}
			})
		}
		check(len(seen) == want, "expected %d total events, found %d", want, len(seen))
	}
	counts := func(want int) bool {
		var inbox, orders, outbox, published int
		must(pool.QueryRow(ctx, `SELECT (SELECT count(*) FROM command_inbox),(SELECT count(*) FROM orders),
            count(*),count(published_at) FROM outbox_messages`).Scan(&inbox, &orders, &outbox, &published))
		return inbox == want && orders == want && outbox == want && published == want
	}
	command := produce("audit-normal", true)
	readEvents(1)
	waitFor("normal 1/1/1 published and committed", func() bool { return counts(1) && committed(command) })
	normal := seen["audit-normal"]
	var id, status string
	var amount int64
	var attempts int
	must(pool.QueryRow(ctx, `SELECT x.id,o.status,o.total_cents,x.attempts FROM outbox_messages x JOIN orders o ON o.id=x.aggregate_id`).Scan(&id, &status, &amount, &attempts))
	check(id == normal.event.EventID && status == "PENDING" && amount == 12900 && attempts == 0, "unexpected normal DB state")
	t.Logf("normal flags=off inbox=1 orders=1 outbox=1 published=true status=%s total_cents=%d attempts=%d command_id=cmd-audit-normal command_offset=%d:%d group_next=%d event_id=%s event_offset=%d:%d key=%s",
		status, amount, attempts, command.Partition, command.Offset, command.Offset+1, id, normal.partition, normal.offset, normal.key)

	a = snapshot()
	const n, period = 300, 50 * time.Millisecond
	begin := time.Now()
	for i := range n {
		time.Sleep(time.Until(begin.Add(time.Duration(i) * period)))
		produce(fmt.Sprintf("audit-load-%03d", i), true)
	}
	readEvents(n + 1)
	waitFor("all workload rows published", func() bool { return counts(n + 1) })
	loadReport("300_commands_target_20_per_s", a, snapshot())
	rows, err := pool.Query(ctx, `SELECT x.aggregate_id, x.id, pg_xact_commit_timestamp(i.xmin), x.published_at, x.attempts
        FROM outbox_messages x JOIN command_inbox i ON i.message_id=x.payload->>'causation_id'
        WHERE x.aggregate_id LIKE 'audit-load-%'`)
	must(err)
	var kafkaMS, markMS []float64
	for rows.Next() {
		var aggregateID, eventID string
		var commit, mark time.Time
		var attempts int
		must(rows.Scan(&aggregateID, &eventID, &commit, &mark, &attempts))
		event := seen[aggregateID]
		check(event.event.EventID == eventID && attempts == 0 && !event.at.Before(commit) && !mark.Before(commit),
			"missing event, retry, or invalid timestamps for %s: commit=%v append=%v mark=%v attempts=%d", aggregateID, commit, event.at, mark, attempts)
		kafkaMS = append(kafkaMS, float64(event.at.Sub(commit))/float64(time.Millisecond))
		markMS = append(markMS, float64(mark.Sub(commit))/float64(time.Millisecond))
	}
	must(rows.Err())
	check(len(kafkaMS) == n, "expected %d latency samples, got %d", n, len(kafkaMS))
	percentiles := func(label string, samples []float64) {
		slices.Sort(samples)
		p := func(q float64) float64 { return samples[int(math.Ceil(q*float64(len(samples))))-1] }
		t.Logf("latency %s n=%d nearest_rank_ms min=%.3f p50=%.3f p95=%.3f p99=%.3f max=%.3f", label, len(samples), samples[0], p(.50), p(.95), p(.99), samples[len(samples)-1])
	}
	percentiles("commit_to_Kafka_LogAppendTime", kafkaMS)
	percentiles("commit_to_PostgreSQL_published_at", markMS)

	poison := produce("audit-failure", false)
	waitFor("poison committed before next command on its partition", func() bool { return committed(poison) })
	check(counts(n+1), "poison changed DB counts")
	t.Logf("poison invalid JSON partition=%d offset=%d group_next=%d unchanged inbox/orders/outbox=%d/%d/%d", poison.Partition, poison.Offset, poison.Offset+1, n+1, n+1, n+1)
	setTopic("max.message.bytes", "128", kmsg.IncrementalAlterConfigOpSet)
	failed := produce("audit-failure", true)
	check(failed.Partition == poison.Partition && failed.Offset == poison.Offset+1, "expected next valid command on poison partition")
	var failID, lastError string
	for expected, delay := range []float64{1, 2, 4} {
		var next time.Time
		var age, remaining float64
		var attempts, backlog int
		var unlocked, published bool
		waitFor("broker rejection", func() bool {
			return pool.QueryRow(ctx, `SELECT id, attempts, next_attempt_at, coalesce(last_error,''),
                locked_by IS NULL AND locked_until IS NULL,published_at IS NOT NULL,
                extract(epoch FROM clock_timestamp()-created_at),extract(epoch FROM next_attempt_at-clock_timestamp()),
                (SELECT count(*) FROM outbox_messages WHERE published_at IS NULL)
                FROM outbox_messages WHERE aggregate_id='audit-failure'`).
				Scan(&failID, &attempts, &next, &lastError, &unlocked, &published, &age, &remaining, &backlog) == nil && attempts >= expected+1
		})
		check(attempts == expected+1 && unlocked && !published && backlog == 1 && remaining > delay-.5 && remaining <= delay+.05 &&
			strings.Contains(lastError, "MESSAGE_TOO_LARGE"), "unexpected send failure state: attempts=%d unlocked=%t published=%t backlog=%d remaining=%.3f last_error=%q",
			attempts, unlocked, published, backlog, remaining, lastError)
		t.Logf("send failure event_id=%s attempts=%d published=%t unlocked=%t next_attempt_at=%s remaining_s=%.3f outbox_age_s=%.3f backlog=%d last_error=%q",
			failID, attempts, published, unlocked, next.UTC().Format(time.RFC3339Nano), remaining, age, backlog, lastError)
	}
	setTopic("max.message.bytes", "", kmsg.IncrementalAlterConfigOpDelete)
	readEvents(n + 2)
	waitFor("recovered without restart", func() bool { return counts(n+2) && committed(failed) })
	var cleared bool
	must(pool.QueryRow(ctx, `SELECT attempts,last_error IS NULL AND locked_by IS NULL AND locked_until IS NULL
        FROM outbox_messages WHERE id=$1`, failID).Scan(&attempts, &cleared))
	recovery := seen["audit-failure"]
	check(cleared && attempts == 3 && recovery.event.EventID == failID, "unexpected recovery state")
	t.Logf("recovered same_event_id=%s attempts=%d published=true last_error_and_lease_cleared=true kafka_offset=%d:%d worker_offset=%d:%d group_next=%d",
		failID, attempts, recovery.partition, recovery.offset, failed.Partition, failed.Offset, failed.Offset+1)
}
