package responses

import "time"

type Monitoring struct {
	ID        string    `json:"id"`
	ProductID string    `json:"productId"`
	Active    bool      `json:"active"`
	CreatedAt time.Time `json:"createdAt"`
	UpdatedAt time.Time `json:"updatedAt"`
}

type Product struct {
	ID        string `json:"id"`
	Title     string `json:"title"`
	Variant   string `json:"variant"`
	Packaging string `json:"packaging"`
}
