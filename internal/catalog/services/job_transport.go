package services

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/ravilock/price-crawler-v2-backend/internal/catalog/models"

	amqp "github.com/rabbitmq/amqp091-go"
)

const (
	// JobExchange and JobQueue are the durable transport names in the plan.
	JobExchange = "crawler.jobs"
	JobQueue    = "crawler.work"

	// These routing keys bind work to one shared queue.
	JobRoutingDiscovery        = "discovery"
	JobRoutingOffer            = "offer.collection"
	JobRoutingPublicationAlert = "publication.alert"
)

func jobRoutingKeys() []string {
	return []string{JobRoutingDiscovery, JobRoutingOffer, JobRoutingPublicationAlert}
}

func validJobRoutingKey(key string) bool {
	for _, allowed := range jobRoutingKeys() {
		if key == allowed {
			return true
		}
	}
	return false
}

// JobRoutingKey maps one internal operation to its routing key.
func JobRoutingKey(operation string) string {
	if operation == models.JobOperationDiscovery {
		return JobRoutingDiscovery
	}
	return JobRoutingOffer
}

// Worker attempt outcomes for the canonical job attempt log.
const (
	JobAttemptCompleted = "completed"
	JobAttemptRetry     = "retry"
	JobAttemptFailed    = "failed"
	JobAttemptSkipped   = "skipped"
	JobAttemptError     = "error"
)

// JobOperationLabel maps one routing key to a safe operation name for a log.
func JobOperationLabel(routingKey string) string {
	switch routingKey {
	case JobRoutingDiscovery:
		return "discovery"
	case JobRoutingOffer:
		return "product_retrieval"
	case JobRoutingPublicationAlert:
		return "publication_alert"
	default:
		return "unknown"
	}
}

// CanonicalJobAttempt is one completed worker attempt. It holds only safe
// identifiers. It never holds credentials, raw payloads, or raw errors.
type CanonicalJobAttempt struct {
	AttemptID string
	Operation string
	Outcome   string
	JobID     string
	SourceID  string
	OfferID   string
	Domain    string
	Duration  time.Duration
}

// WriteCanonicalJobAttempt writes one structured worker attempt summary.
func WriteCanonicalJobAttempt(logger *slog.Logger, event CanonicalJobAttempt) {
	if logger == nil {
		return
	}
	attrs := []any{
		"attempt_id", event.AttemptID,
		"operation", event.Operation,
		"outcome", event.Outcome,
		"duration_ms", event.Duration.Milliseconds(),
	}
	if observationID.MatchString(event.JobID) {
		attrs = append(attrs, "job_id", event.JobID)
	}
	if safeLogID.MatchString(event.SourceID) {
		attrs = append(attrs, "source_id", event.SourceID)
	}
	if len(event.OfferID) == 24 && safeLogID.MatchString(event.OfferID) {
		attrs = append(attrs, "offer_id", event.OfferID)
	}
	if safeLogHost.MatchString(event.Domain) {
		attrs = append(attrs, "domain", event.Domain)
	}
	logger.Info("canonical_job_attempt", attrs...)
}

// JobTransport wraps one RabbitMQ channel. It sends only the job ID and waits
// for a publisher confirmation before a send is treated as complete. One
// publish runs at a time so a confirmation or return always belongs to the
// in-flight call.
type JobTransport struct {
	conn      *amqp.Connection
	channel   *amqp.Channel
	confirms  <-chan amqp.Confirmation
	returns   <-chan amqp.Return
	publishMu sync.Mutex
}

// DialJobTransport connects and declares the durable exchange, queue, and bindings.
func DialJobTransport(url string) (*JobTransport, error) {
	conn, err := amqp.Dial(url)
	if err != nil {
		return nil, err
	}
	channel, err := conn.Channel()
	if err != nil {
		_ = conn.Close()
		return nil, err
	}
	if err := channel.ExchangeDeclare(JobExchange, "direct", true, false, false, false, nil); err != nil {
		_ = channel.Close()
		_ = conn.Close()
		return nil, err
	}
	if _, err := channel.QueueDeclare(JobQueue, true, false, false, false, nil); err != nil {
		_ = channel.Close()
		_ = conn.Close()
		return nil, err
	}
	for _, key := range jobRoutingKeys() {
		if err := channel.QueueBind(JobQueue, key, JobExchange, false, nil); err != nil {
			_ = channel.Close()
			_ = conn.Close()
			return nil, err
		}
	}
	if err := channel.Confirm(false); err != nil {
		_ = channel.Close()
		_ = conn.Close()
		return nil, err
	}
	return &JobTransport{
		conn: conn, channel: channel,
		confirms: channel.NotifyPublish(make(chan amqp.Confirmation, 64)),
		returns:  channel.NotifyReturn(make(chan amqp.Return, 64)),
	}, nil
}

// Publish sends one persistent reference. Mandatory routing and a publisher
// confirmation are both required for success. A publish mutex serializes
// calls, and the delivery tag ties the confirmation to this publish so a
// stale confirmation from an earlier call can never mark this job as sent.
func (t *JobTransport) Publish(ctx context.Context, routingKey, jobID string) error {
	if !validJobRoutingKey(routingKey) {
		return errors.New("unknown job routing key")
	}
	t.publishMu.Lock()
	defer t.publishMu.Unlock()
	messageID, err := newUUID()
	if err != nil {
		return err
	}
	expected := t.channel.GetNextPublishSeqNo()
	if expected == 0 {
		return errors.New("publisher confirmations are disabled")
	}
	err = t.channel.PublishWithContext(ctx, JobExchange, routingKey, true, false, amqp.Publishing{
		DeliveryMode: amqp.Persistent,
		ContentType:  "text/plain",
		MessageId:    messageID,
		Body:         []byte(jobID),
		Timestamp:    time.Now().UTC(),
	})
	if err != nil {
		// Leave any confirmation for later calls; they discard stale tags.
		return err
	}
	for {
		select {
		case confirmation := <-t.confirms:
			if confirmation.DeliveryTag < expected {
				// A confirmation for an earlier call that ended early.
				continue
			}
			if !confirmation.Ack {
				return errors.New("publisher did not confirm the job")
			}
			// A returned message is written to the returns channel before the
			// confirmation is dispatched, so drain every queued return and look
			// for ours. Do not stop at the first stale return.
			for {
				select {
				case returned := <-t.returns:
					if returned.MessageId == messageID {
						return fmt.Errorf("job was returned unrouted: %d", returned.ReplyCode)
					}
				default:
					return nil
				}
			}
		case returned := <-t.returns:
			if returned.MessageId == messageID {
				return fmt.Errorf("job was returned unrouted: %d", returned.ReplyCode)
			}
			// A return for an earlier call; keep waiting for our confirmation.
		case <-ctx.Done():
			// The confirmation may still arrive; the next call discards it by tag.
			return ctx.Err()
		}
	}
}

func (t *JobTransport) Close() error {
	if t.channel != nil {
		_ = t.channel.Close()
	}
	if t.conn != nil {
		return t.conn.Close()
	}
	return nil
}

// JobHandler runs one delivered job ID. A nil result means the durable outcome
// or retry state exists and the message can be acknowledged.
type JobHandler interface {
	HandleJob(context.Context, string, string) error
}

// Consume reads the shared queue and acknowledges each message only after the
// handler reports a durable result or retry state. Up to `concurrency`
// deliveries run at the same time.
func (t *JobTransport) Consume(ctx context.Context, concurrency int, handler JobHandler) error {
	if concurrency < 1 {
		concurrency = 1
	}
	if err := t.channel.Qos(concurrency, 0, false); err != nil {
		return err
	}
	deliveries, err := t.channel.Consume(JobQueue, "", false, false, false, false, nil)
	if err != nil {
		return err
	}
	slots := make(chan struct{}, concurrency)
	var workers sync.WaitGroup
	for {
		select {
		case <-ctx.Done():
			workers.Wait()
			return nil
		case delivery, ok := <-deliveries:
			if !ok {
				workers.Wait()
				return errors.New("job delivery channel closed")
			}
			slots <- struct{}{}
			workers.Add(1)
			go func(delivery amqp.Delivery) {
				defer workers.Done()
				defer func() { <-slots }()
				jobID := string(delivery.Body)
				if handleErr := handler.HandleJob(ctx, delivery.RoutingKey, jobID); handleErr != nil {
					_ = delivery.Nack(false, true)
					return
				}
				_ = delivery.Ack(false)
			}(delivery)
		}
	}
}

// jobPublisher sends one job reference to the broker.
type jobPublisher interface {
	Publish(context.Context, string, string) error
}

// dispatchStore is the durable delivery state the dispatcher owns.
type dispatchStore interface {
	ClaimDispatch(context.Context, string, string, time.Time, time.Time) (bool, error)
	MarkDispatched(context.Context, string, string, time.Time) (bool, error)
	ReleaseDispatch(context.Context, string, string, time.Time) (bool, error)
	RecoverableDispatches(context.Context, time.Time, int) ([]models.CollectionJob, error)
	ExpiredClaims(context.Context, time.Time, int) ([]models.CollectionJob, error)
	ResetExpiredClaim(context.Context, string, time.Time) (bool, error)
	RequeueUnclaimed(context.Context, string, time.Time) (bool, error)
}

// JobDispatcher claims the durable delivery of a saved cycle before sending.
// A missing publisher leaves the cycle pending so the worker recovery scan can
// send it later.
type JobDispatcher struct {
	jobs      dispatchStore
	publisher jobPublisher
	now       func() time.Time
	lease     time.Duration
}

func NewJobDispatcher(jobs dispatchStore, publisher jobPublisher) *JobDispatcher {
	return &JobDispatcher{jobs: jobs, publisher: publisher, now: func() time.Time { return time.Now().UTC() }, lease: 30 * time.Second}
}

// DispatchJob sends one saved cycle when no other worker holds its delivery.
func (d *JobDispatcher) DispatchJob(ctx context.Context, job models.CollectionJob) (bool, error) {
	if d.publisher == nil || !job.Open {
		return false, nil
	}
	now := d.now()
	token, err := newUUID()
	if err != nil {
		return false, err
	}
	claimed, err := d.jobs.ClaimDispatch(ctx, job.ID, token, now, now.Add(d.lease))
	if err != nil {
		return false, err
	}
	if !claimed {
		return false, nil
	}
	if err := d.publisher.Publish(ctx, JobRoutingKey(job.Operation), job.ID); err != nil {
		_, _ = d.jobs.ReleaseDispatch(context.Background(), job.ID, token, time.Now().UTC())
		return false, err
	}
	matched, err := d.jobs.MarkDispatched(ctx, job.ID, token, d.now())
	return matched, err
}

// DispatchDue sends unsent cycles, due retries, and expired dispatch leases.
func (d *JobDispatcher) DispatchDue(ctx context.Context, limit int) (int, error) {
	if d.publisher == nil {
		return 0, nil
	}
	jobs, err := d.jobs.RecoverableDispatches(ctx, d.now(), limit)
	if err != nil {
		return 0, err
	}
	sent := 0
	for _, job := range jobs {
		ok, err := d.DispatchJob(ctx, job)
		if err != nil {
			return sent, err
		}
		if ok {
			sent++
		}
	}
	return sent, nil
}

// RecoverDue clears expired claims, then sends every recoverable cycle.
func (d *JobDispatcher) RecoverDue(ctx context.Context, limit int) (int, error) {
	if d.publisher == nil {
		return 0, nil
	}
	now := d.now()
	expired, err := d.jobs.ExpiredClaims(ctx, now, limit)
	if err != nil {
		return 0, err
	}
	for _, job := range expired {
		_, _ = d.jobs.ResetExpiredClaim(ctx, job.ID, now)
	}
	return d.DispatchDue(ctx, limit)
}

// Requeue returns one failed delivery to the pending state for recovery.
func (d *JobDispatcher) Requeue(ctx context.Context, jobID string) error {
	_, err := d.jobs.RequeueUnclaimed(ctx, jobID, d.now())
	return err
}
