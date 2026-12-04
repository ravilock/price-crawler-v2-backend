package services

import (
	"context"
	"testing"
	"time"

	"github.com/ravilock/price-crawler-v2-backend/internal/monitoring"
	"github.com/ravilock/price-crawler-v2-backend/internal/monitoring/models"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
)

func TestGroupCreateTrimsAndFlushes(t *testing.T) {
	now := time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)
	owner := bson.NewObjectID()
	store := &groupServiceTestStore{}
	service := NewGroupService(store)
	service.SetClock(fixedClock{now: now})

	group, err := service.Create(t.Context(), owner, "  Trip ideas  ")

	require.NoError(t, err)
	require.Equal(t, "Trip ideas", group.Name)
	require.Equal(t, owner, group.OwnerID)
	require.Len(t, group.PendingAudits, 1)
	require.Equal(t, models.AuditActionGroupCreate, group.PendingAudits[0].Action)
	require.Equal(t, 1, store.flushGroupCalls)
}

func TestGroupCreateRejectsInvalidNames(t *testing.T) {
	long := ""
	for i := 0; i < 101; i++ {
		long += "x"
	}
	for name, value := range map[string]string{"empty": "", "blank": "   ", "long": long, "line break": "build\nlist", "carriage return": "build\rlist"} {
		t.Run(name, func(t *testing.T) {
			store := &groupServiceTestStore{}
			service := NewGroupService(store)
			_, err := service.Create(t.Context(), bson.NewObjectID(), value)
			require.ErrorIs(t, err, monitoring.ErrInvalidInput)
			require.True(t, store.insertedGroup.ID.IsZero())
		})
	}
}

func TestGroupListDelegates(t *testing.T) {
	owner := bson.NewObjectID()
	store := &groupServiceTestStore{groupViews: []models.GroupView{{Group: models.Group{ID: bson.NewObjectID(), Name: "A"}}}}
	service := NewGroupService(store)

	views, err := service.List(t.Context(), owner)

	require.NoError(t, err)
	require.Len(t, views, 1)
}

func TestGroupGetReturnsItemsAndCount(t *testing.T) {
	owner, id := bson.NewObjectID(), bson.NewObjectID()
	store := &groupServiceTestStore{
		group:     models.Group{ID: id, Name: "A"},
		itemViews: []models.GroupItemView{{ProductID: bson.NewObjectID()}},
	}
	service := NewGroupService(store)

	view, err := service.Get(t.Context(), owner, id)

	require.NoError(t, err)
	require.Equal(t, 1, view.ItemCount)
	require.Len(t, view.Items, 1)
}

func TestGroupRenameFlushes(t *testing.T) {
	now := time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)
	owner, id := bson.NewObjectID(), bson.NewObjectID()
	store := &groupServiceTestStore{renamed: models.Group{ID: id, Name: "New"}}
	service := NewGroupService(store)
	service.SetClock(fixedClock{now: now})

	group, err := service.Rename(t.Context(), owner, id, "New")

	require.NoError(t, err)
	require.Equal(t, "New", group.Name)
	require.Equal(t, 1, store.flushGroupCalls)
}

func TestGroupDeleteStopsItemsAndRemovesTombstones(t *testing.T) {
	owner, id := bson.NewObjectID(), bson.NewObjectID()
	store := &groupServiceTestStore{deleted: models.Group{ID: id}}
	service := NewGroupService(store)

	err := service.Delete(t.Context(), owner, id)

	require.NoError(t, err)
	require.True(t, store.stopItemsCalled)
	require.True(t, store.removeItemsCalled)
	require.True(t, store.removeGroupCalled)
	require.Equal(t, 1, store.flushGroupCalls)
}

func TestGroupAddProductChecksGroupAndProduct(t *testing.T) {
	t.Run("missing group", func(t *testing.T) {
		store := &groupServiceTestStore{getErr: monitoring.ErrNotFound}
		service := NewGroupService(store)
		_, err := service.AddProduct(t.Context(), bson.NewObjectID(), bson.NewObjectID(), bson.NewObjectID())
		require.ErrorIs(t, err, monitoring.ErrNotFound)
	})
	t.Run("missing product", func(t *testing.T) {
		store := &groupServiceTestStore{group: models.Group{ID: bson.NewObjectID()}, productErr: monitoring.ErrNotFound}
		service := NewGroupService(store)
		_, err := service.AddProduct(t.Context(), bson.NewObjectID(), bson.NewObjectID(), bson.NewObjectID())
		require.ErrorIs(t, err, monitoring.ErrNotFound)
	})
}

func TestGroupAddProductRejectsDuplicate(t *testing.T) {
	owner := bson.NewObjectID()
	store := &groupServiceTestStore{group: models.Group{ID: bson.NewObjectID()}, addErr: monitoring.ErrGroupDuplicate}
	service := NewGroupService(store)

	_, err := service.AddProduct(t.Context(), owner, bson.NewObjectID(), bson.NewObjectID())

	require.ErrorIs(t, err, monitoring.ErrGroupDuplicate)
}

func TestGroupAddProductFlushesAndReturnsView(t *testing.T) {
	owner, groupID, productID := bson.NewObjectID(), bson.NewObjectID(), bson.NewObjectID()
	store := &groupServiceTestStore{
		group:    models.Group{ID: groupID},
		itemView: models.GroupItemView{ProductID: productID, Title: "PLA"},
	}
	service := NewGroupService(store)

	view, err := service.AddProduct(t.Context(), owner, groupID, productID)

	require.NoError(t, err)
	require.Equal(t, productID, view.ProductID)
	require.Equal(t, 1, store.flushItemCalls)
	require.Equal(t, productID, store.insertedItem.ProductID)
}

func TestGroupRemoveProductRequiresLiveItem(t *testing.T) {
	store := &groupServiceTestStore{group: models.Group{ID: bson.NewObjectID()}, findErr: monitoring.ErrNotFound}
	service := NewGroupService(store)

	err := service.RemoveProduct(t.Context(), bson.NewObjectID(), bson.NewObjectID(), bson.NewObjectID())

	require.ErrorIs(t, err, monitoring.ErrNotFound)
}

func TestGroupRemoveProductFlushesAndRemovesTombstone(t *testing.T) {
	owner, groupID, productID := bson.NewObjectID(), bson.NewObjectID(), bson.NewObjectID()
	item := models.GroupItem{ID: bson.NewObjectID(), GroupID: groupID, ProductID: productID}
	store := &groupServiceTestStore{group: models.Group{ID: groupID}, item: item}
	service := NewGroupService(store)

	err := service.RemoveProduct(t.Context(), owner, groupID, productID)

	require.NoError(t, err)
	require.Equal(t, 1, store.flushItemCalls)
	require.True(t, store.removeItemCalled)
}

func TestGroupAddProductRemovesOrphanWhenGroupDeleted(t *testing.T) {
	owner, groupID, productID := bson.NewObjectID(), bson.NewObjectID(), bson.NewObjectID()
	store := &groupServiceTestStore{
		itemView: models.GroupItemView{ProductID: productID},
		getResults: []groupGetResult{
			{group: models.Group{ID: groupID}},
			{err: monitoring.ErrNotFound},
		},
	}
	service := NewGroupService(store)

	_, err := service.AddProduct(t.Context(), owner, groupID, productID)

	require.ErrorIs(t, err, monitoring.ErrNotFound)
	require.True(t, store.deleteItemCalled, "an orphan item must be removed")
	require.Equal(t, 1, store.flushItemCalls, "the orphan add audit is preserved before removal")
}

func TestGroupAddProductKeepsItemOnTransientError(t *testing.T) {
	owner, groupID, productID := bson.NewObjectID(), bson.NewObjectID(), bson.NewObjectID()
	store := &groupServiceTestStore{
		getResults: []groupGetResult{
			{group: models.Group{ID: groupID}},
			{err: monitoring.ErrUnavailable},
		},
	}
	service := NewGroupService(store)

	_, err := service.AddProduct(t.Context(), owner, groupID, productID)

	require.ErrorIs(t, err, monitoring.ErrUnavailable)
	require.False(t, store.deleteItemCalled, "a transient error must not discard the item")
}

func TestGroupDeleteFlushesItemAudits(t *testing.T) {
	owner, id := bson.NewObjectID(), bson.NewObjectID()
	store := &groupServiceTestStore{deleted: models.Group{ID: id}}
	service := NewGroupService(store)

	err := service.Delete(t.Context(), owner, id)

	require.NoError(t, err)
	require.True(t, store.flushGroupItemsCalled, "item audits must flush before tombstone removal")
	require.True(t, store.removeItemsCalled)
}

type groupGetResult struct {
	group models.Group
	err   error
}

type groupServiceTestStore struct {
	group                 models.Group
	getErr                error
	getResults            []groupGetResult
	getIndex              int
	groupViews            []models.GroupView
	itemViews             []models.GroupItemView
	renamed               models.Group
	deleted               models.Group
	productErr            error
	insertedGroup         models.Group
	addErr                error
	insertedItem          models.GroupItem
	item                  models.GroupItem
	itemView              models.GroupItemView
	findErr               error
	stopItemsCalled       bool
	removeItemsCalled     bool
	removeGroupCalled     bool
	removeItemCalled      bool
	deleteItemCalled      bool
	flushGroupItemsCalled bool
	flushGroupCalls       int
	flushItemCalls        int
}

func (s *groupServiceTestStore) CheckProduct(context.Context, bson.ObjectID) error {
	return s.productErr
}
func (s *groupServiceTestStore) InsertGroup(_ context.Context, group models.Group) error {
	s.insertedGroup = group
	return nil
}
func (s *groupServiceTestStore) ListGroups(context.Context, bson.ObjectID) ([]models.GroupView, error) {
	return s.groupViews, nil
}
func (s *groupServiceTestStore) GetGroup(context.Context, bson.ObjectID, bson.ObjectID) (models.Group, error) {
	if len(s.getResults) > 0 {
		result := s.getResults[s.getIndex]
		if s.getIndex < len(s.getResults)-1 {
			s.getIndex++
		}
		return result.group, result.err
	}
	return s.group, s.getErr
}
func (s *groupServiceTestStore) RenameGroup(_ context.Context, _, _ bson.ObjectID, _ string, _ time.Time) (models.Group, error) {
	return s.renamed, nil
}
func (s *groupServiceTestStore) DeleteGroup(context.Context, bson.ObjectID, bson.ObjectID, time.Time) (models.Group, error) {
	return s.deleted, nil
}
func (s *groupServiceTestStore) StopGroupItems(context.Context, bson.ObjectID, bson.ObjectID, time.Time) error {
	s.stopItemsCalled = true
	return nil
}
func (s *groupServiceTestStore) RemoveGroupTombstone(context.Context, bson.ObjectID, bson.ObjectID) error {
	s.removeGroupCalled = true
	return nil
}
func (s *groupServiceTestStore) RemoveGroupItemTombstones(context.Context, bson.ObjectID, bson.ObjectID) error {
	s.removeItemsCalled = true
	return nil
}
func (s *groupServiceTestStore) AddItem(_ context.Context, item models.GroupItem) error {
	s.insertedItem = item
	return s.addErr
}
func (s *groupServiceTestStore) FindItem(context.Context, bson.ObjectID, bson.ObjectID, bson.ObjectID) (models.GroupItem, error) {
	return s.item, s.findErr
}
func (s *groupServiceTestStore) RemoveItem(context.Context, bson.ObjectID, models.GroupItem, time.Time) (models.GroupItem, error) {
	return s.item, nil
}
func (s *groupServiceTestStore) RemoveItemTombstone(context.Context, bson.ObjectID, bson.ObjectID) error {
	s.removeItemCalled = true
	return nil
}
func (s *groupServiceTestStore) ListItems(context.Context, bson.ObjectID, bson.ObjectID) ([]models.GroupItemView, error) {
	return s.itemViews, nil
}
func (s *groupServiceTestStore) ItemView(context.Context, bson.ObjectID, bson.ObjectID) (models.GroupItemView, error) {
	return s.itemView, nil
}
func (s *groupServiceTestStore) FlushGroupAudits(context.Context, bson.ObjectID, bson.ObjectID) error {
	s.flushGroupCalls++
	return nil
}
func (s *groupServiceTestStore) FlushItemAudits(context.Context, bson.ObjectID, bson.ObjectID) error {
	s.flushItemCalls++
	return nil
}
func (s *groupServiceTestStore) FlushGroupItemAudits(context.Context, bson.ObjectID, bson.ObjectID) error {
	s.flushGroupItemsCalled = true
	return nil
}
func (s *groupServiceTestStore) DeleteItem(context.Context, bson.ObjectID, bson.ObjectID) error {
	s.deleteItemCalled = true
	return nil
}
