package services

import (
	"context"
	"errors"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/ravilock/price-crawler-v2-backend/internal/monitoring"
	"github.com/ravilock/price-crawler-v2-backend/internal/monitoring/models"
	"go.mongodb.org/mongo-driver/v2/bson"
)

// groupStore is the durable group and item data the group service owns.
type groupStore interface {
	CheckProduct(context.Context, bson.ObjectID) error
	InsertGroup(context.Context, models.Group) error
	ListGroups(context.Context, bson.ObjectID) ([]models.GroupView, error)
	GetGroup(context.Context, bson.ObjectID, bson.ObjectID) (models.Group, error)
	RenameGroup(context.Context, bson.ObjectID, bson.ObjectID, string, time.Time) (models.Group, error)
	DeleteGroup(context.Context, bson.ObjectID, bson.ObjectID, time.Time) (models.Group, error)
	StopGroupItems(context.Context, bson.ObjectID, bson.ObjectID, time.Time) error
	RemoveGroupTombstone(context.Context, bson.ObjectID, bson.ObjectID) error
	RemoveGroupItemTombstones(context.Context, bson.ObjectID, bson.ObjectID) error
	AddItem(context.Context, models.GroupItem) error
	FindItem(context.Context, bson.ObjectID, bson.ObjectID, bson.ObjectID) (models.GroupItem, error)
	RemoveItem(context.Context, bson.ObjectID, models.GroupItem, time.Time) (models.GroupItem, error)
	RemoveItemTombstone(context.Context, bson.ObjectID, bson.ObjectID) error
	DeleteItem(context.Context, bson.ObjectID, bson.ObjectID) error
	ListItems(context.Context, bson.ObjectID, bson.ObjectID) ([]models.GroupItemView, error)
	ItemView(context.Context, bson.ObjectID, bson.ObjectID) (models.GroupItemView, error)
	FlushGroupAudits(context.Context, bson.ObjectID, bson.ObjectID) error
	FlushItemAudits(context.Context, bson.ObjectID, bson.ObjectID) error
	FlushGroupItemAudits(context.Context, bson.ObjectID, bson.ObjectID) error
}

// GroupService manages private interest groups and their catalog products.
type GroupService struct {
	store groupStore
	clock Clock
}

func NewGroupService(store groupStore) *GroupService {
	return &GroupService{store: store, clock: SystemClock{}}
}

// SetClock replaces the service clock in tests.
func (s *GroupService) SetClock(clock Clock) {
	if clock != nil {
		s.clock = clock
	}
}

// List returns the owner groups newest first with their item counts.
func (s *GroupService) List(ctx context.Context, owner bson.ObjectID) ([]models.GroupView, error) {
	return s.store.ListGroups(ctx, owner)
}

// Create saves one new private group and flushes its audit.
func (s *GroupService) Create(ctx context.Context, owner bson.ObjectID, name string) (models.Group, error) {
	trimmed, err := normalizeGroupName(name)
	if err != nil {
		return models.Group{}, err
	}
	now := s.clock.Now()
	id := bson.NewObjectID()
	group := models.Group{
		ID: id, OwnerID: owner, Name: trimmed, CreatedAt: now, UpdatedAt: now,
		PendingAudits: []models.PendingAudit{{
			EventKey:   groupEventKey(models.AuditActionGroupCreate, id),
			Action:     models.AuditActionGroupCreate,
			ActorID:    owner,
			EntityID:   id,
			EntityType: models.AuditEntityInterestGroup,
			Time:       now,
			After:      bson.M{"name": trimmed},
		}},
	}
	if err := s.store.InsertGroup(ctx, group); err != nil {
		return models.Group{}, err
	}
	if err := s.store.FlushGroupAudits(ctx, owner, id); err != nil {
		return models.Group{}, err
	}
	return group, nil
}

// Get returns one own group with its catalog product items.
func (s *GroupService) Get(ctx context.Context, owner, id bson.ObjectID) (models.GroupView, error) {
	group, err := s.store.GetGroup(ctx, owner, id)
	if err != nil {
		return models.GroupView{}, err
	}
	items, err := s.store.ListItems(ctx, owner, id)
	if err != nil {
		return models.GroupView{}, err
	}
	return models.GroupView{Group: group, ItemCount: len(items), Items: items}, nil
}

// Rename changes one own group name and flushes its audit.
func (s *GroupService) Rename(ctx context.Context, owner, id bson.ObjectID, name string) (models.Group, error) {
	trimmed, err := normalizeGroupName(name)
	if err != nil {
		return models.Group{}, err
	}
	updated, err := s.store.RenameGroup(ctx, owner, id, trimmed, s.clock.Now())
	if err != nil {
		return models.Group{}, err
	}
	if err := s.store.FlushGroupAudits(ctx, owner, id); err != nil {
		return models.Group{}, err
	}
	return updated, nil
}

// Delete hides one own group, stops its items, flushes its audit, and removes
// the tombstones. Catalog products and monitorings stay untouched.
func (s *GroupService) Delete(ctx context.Context, owner, id bson.ObjectID) error {
	now := s.clock.Now()
	if _, err := s.store.DeleteGroup(ctx, owner, id, now); err != nil {
		return err
	}
	if err := s.store.StopGroupItems(ctx, owner, id, now); err != nil {
		return err
	}
	if err := s.store.FlushGroupItemAudits(ctx, owner, id); err != nil {
		return err
	}
	if err := s.store.FlushGroupAudits(ctx, owner, id); err != nil {
		return err
	}
	if err := s.store.RemoveGroupItemTombstones(ctx, owner, id); err != nil {
		return err
	}
	return s.store.RemoveGroupTombstone(ctx, owner, id)
}

// AddProduct adds one existing catalog product to one own group.
func (s *GroupService) AddProduct(ctx context.Context, owner, groupID, productID bson.ObjectID) (models.GroupItemView, error) {
	if _, err := s.store.GetGroup(ctx, owner, groupID); err != nil {
		return models.GroupItemView{}, err
	}
	if err := s.store.CheckProduct(ctx, productID); err != nil {
		return models.GroupItemView{}, err
	}
	now := s.clock.Now()
	id := bson.NewObjectID()
	item := models.GroupItem{
		ID: id, GroupID: groupID, OwnerID: owner, ProductID: productID, CreatedAt: now,
		PendingAudits: []models.PendingAudit{{
			EventKey:   groupEventKey(models.AuditActionGroupItemAdd, id),
			Action:     models.AuditActionGroupItemAdd,
			ActorID:    owner,
			EntityID:   id,
			EntityType: models.AuditEntityInterestGroupItem,
			Time:       now,
			After:      bson.M{"group_id": groupID, "product_id": productID},
		}},
	}
	if err := s.store.AddItem(ctx, item); err != nil {
		return models.GroupItemView{}, err
	}
	// A concurrent group deletion can stop items between the liveness check and
	// this insert. Re-check and remove the orphan so no live item survives. A
	// transient storage error keeps the item for the worker to reconcile.
	if _, err := s.store.GetGroup(ctx, owner, groupID); err != nil {
		if errors.Is(err, monitoring.ErrNotFound) {
			// Keep the item add audit before the orphan removal. A failed flush
			// leaves the item for the reconciler.
			if flushErr := s.store.FlushItemAudits(ctx, owner, id); flushErr == nil {
				_ = s.store.DeleteItem(ctx, owner, id)
			}
		}
		return models.GroupItemView{}, err
	}
	if err := s.store.FlushItemAudits(ctx, owner, id); err != nil {
		return models.GroupItemView{}, err
	}
	return s.store.ItemView(ctx, owner, id)
}

// RemoveProduct removes one catalog product from one own group.
func (s *GroupService) RemoveProduct(ctx context.Context, owner, groupID, productID bson.ObjectID) error {
	if _, err := s.store.GetGroup(ctx, owner, groupID); err != nil {
		return err
	}
	item, err := s.store.FindItem(ctx, owner, groupID, productID)
	if err != nil {
		return err
	}
	if _, err := s.store.RemoveItem(ctx, owner, item, s.clock.Now()); err != nil {
		return err
	}
	if err := s.store.FlushItemAudits(ctx, owner, item.ID); err != nil {
		return err
	}
	return s.store.RemoveItemTombstone(ctx, owner, item.ID)
}

// normalizeGroupName trims one group name and enforces the 1 to 100 character
// limit.
func normalizeGroupName(name string) (string, error) {
	trimmed := strings.TrimSpace(name)
	if trimmed == "" || utf8.RuneCountInString(trimmed) > 100 || strings.ContainsAny(trimmed, "\r\n\u2028\u2029") {
		return "", monitoring.ErrInvalidInput
	}
	return trimmed, nil
}

func groupEventKey(action string, id bson.ObjectID) string {
	return action + ":" + id.Hex()
}
