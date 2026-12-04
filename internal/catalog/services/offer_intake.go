package services

import (
	"context"
	"crypto/rand"
	"errors"
	"sync"
	"time"

	"github.com/ravilock/price-crawler-v2-backend/internal/catalog"
)

var errCapacityChanged = errors.New("capacity reservation changed")

type capacityStore interface {
	Reserve(context.Context, string, string, int32, time.Time, time.Time) (bool, error)
	Commit(context.Context, string, string, time.Time) (bool, error)
	Release(context.Context, string, string, time.Time) (bool, error)
	ReconcileAll(context.Context, time.Time) error
}

// OfferCapacityService issues one recoverable reservation for each new or
// reactivated offer. Active offers stay active when the limit falls.
type OfferCapacityService struct {
	store capacityStore
	now   func() time.Time
	lease time.Duration
}

func NewOfferCapacity(store capacityStore) *OfferCapacityService {
	return &OfferCapacityService{store: store, now: func() time.Time { return time.Now().UTC() }, lease: 30 * time.Second}
}

// Recover reconciles every source after a restart and removes expired
// in-flight reservations.
func (s *OfferCapacityService) Recover(ctx context.Context) error {
	if s == nil || s.store == nil {
		return nil
	}
	return s.store.ReconcileAll(ctx, s.now())
}

// Reserve takes one in-flight place. A false result is an offer-limit denial.
func (s *OfferCapacityService) Reserve(ctx context.Context, source string, limit int32) (*CapacityLease, error) {
	if s == nil || s.store == nil || source == "" || limit < 1 || limit > maxActiveOfferLimit() {
		return nil, catalog.ErrOfferLimit
	}
	token, err := newUUID()
	if err != nil {
		return nil, err
	}
	now := s.now()
	reserved, err := s.store.Reserve(ctx, source, token, limit, now, now.Add(s.lease))
	if err != nil {
		return nil, err
	}
	if !reserved {
		return nil, catalog.ErrOfferLimit
	}
	return &CapacityLease{store: s.store, source: source, token: token, now: s.now}, nil
}

// CapacityLease is one in-flight registration. Commit keeps the offer active;
// Release returns the place without changing the active count.
type CapacityLease struct {
	store  capacityStore
	source string
	token  string
	now    func() time.Time
	mu     sync.Mutex
	closed bool
}

func (l *CapacityLease) Commit(ctx context.Context) error {
	return l.finish(ctx, true)
}

func (l *CapacityLease) Release(ctx context.Context) error {
	return l.finish(ctx, false)
}

func (l *CapacityLease) finish(ctx context.Context, commit bool) error {
	if l == nil {
		return nil
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return errCapacityChanged
	}
	l.closed = true
	var matched bool
	var err error
	if commit {
		matched, err = l.store.Commit(ctx, l.source, l.token, l.now())
	} else {
		matched, err = l.store.Release(ctx, l.source, l.token, l.now())
	}
	if err != nil {
		return err
	}
	if !matched {
		return errCapacityChanged
	}
	return nil
}

func newUUID() (string, error) {
	var value [16]byte
	if _, err := rand.Read(value[:]); err != nil {
		return "", err
	}
	value[6] = (value[6] & 0x0f) | 0x40
	value[8] = (value[8] & 0x3f) | 0x80
	const hex = "0123456789abcdef"
	out := make([]byte, 0, 36)
	for index, byteValue := range value {
		if index == 4 || index == 6 || index == 8 || index == 10 {
			out = append(out, '-')
		}
		out = append(out, hex[byteValue>>4], hex[byteValue&0x0f])
	}
	return string(out), nil
}
