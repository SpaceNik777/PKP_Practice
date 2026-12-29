package querypg

import (
	"context"
	"errors"

	"example.com/orderflow/internal/query"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type Store struct{ DB *pgxpool.Pool }

func (s Store) Find(ctx context.Context, id string) (query.Summary, error) {
	var v query.Summary
	err := s.DB.QueryRow(ctx, "SELECT id,version,status,total_cents,item_count FROM summaries WHERE id=$1", id).Scan(&v.ID, &v.Version, &v.Status, &v.TotalCents, &v.ItemCount)
	if errors.Is(err, pgx.ErrNoRows) {
		err = query.ErrNotFound
	}
	return v, err
}

func (s Store) List(ctx context.Context, cursor string, limit int) (query.Page, error) {
	rows, err := s.DB.Query(ctx, "SELECT id,version,status,total_cents,item_count FROM summaries WHERE id>$1 ORDER BY id LIMIT $2", cursor, limit+1)
	if err != nil {
		return query.Page{}, err
	}
	defer rows.Close()
	page := query.Page{Items: make([]query.Summary, 0, limit)}
	for rows.Next() {
		var v query.Summary
		if err = rows.Scan(&v.ID, &v.Version, &v.Status, &v.TotalCents, &v.ItemCount); err != nil {
			return query.Page{}, err
		}
		page.Items = append(page.Items, v)
	}
	if err = rows.Err(); err != nil {
		return query.Page{}, err
	}
	if len(page.Items) > limit {
		page.Items = page.Items[:limit]
		page.Next = page.Items[limit-1].ID
	}
	return page, nil
}
