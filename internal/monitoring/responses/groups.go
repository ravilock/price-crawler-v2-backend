package responses

import "time"

// Group is one interest group summary response.
type Group struct {
	ID        string    `json:"id"`
	Name      string    `json:"name"`
	ItemCount int       `json:"itemCount"`
	CreatedAt time.Time `json:"createdAt"`
	UpdatedAt time.Time `json:"updatedAt"`
}

// GroupDetail is one interest group with its catalog product items.
type GroupDetail struct {
	Group
	Items []GroupItem `json:"items"`
}

// GroupItem is one catalog product item of an interest group.
type GroupItem struct {
	ProductID string    `json:"productId"`
	Title     string    `json:"title"`
	Variant   string    `json:"variant"`
	Packaging string    `json:"packaging"`
	AddedAt   time.Time `json:"addedAt"`
}
