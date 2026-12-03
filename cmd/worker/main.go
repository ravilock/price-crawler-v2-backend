package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/url"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/ravilock/price-crawler-v2-backend/internal/catalog"
	"github.com/ravilock/price-crawler-v2-backend/internal/catalog/models"
	catalogrepositories "github.com/ravilock/price-crawler-v2-backend/internal/catalog/repositories"
	catalogservices "github.com/ravilock/price-crawler-v2-backend/internal/catalog/services"
	monitoringservices "github.com/ravilock/price-crawler-v2-backend/internal/monitoring/services"

	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

const (
	databaseName     = "price_crawler"
	recoveryInterval = 10 * time.Second
	scanBatch        = 100
)

func main() {
	command := "worker"
	if len(os.Args) > 1 {
		command = os.Args[1]
	}
	logger := slog.New(slog.NewJSONHandler(os.Stderr, nil))
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	if err := run(ctx, logger, command); err != nil {
		logger.Error("worker stopped", "reason", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, logger *slog.Logger, command string) error {
	mongoURI, user := os.Getenv("MONGO_URI"), os.Getenv("MONGO_APP_USERNAME")
	password, err := os.ReadFile(os.Getenv("MONGO_APP_PASSWORD_FILE"))
	if err != nil || mongoURI == "" || user == "" || strings.TrimRight(string(password), "\n") == "" {
		return errors.New("MongoDB configuration is incomplete")
	}
	dbClient, err := mongo.Connect(options.Client().ApplyURI(mongoURI).
		SetAuth(options.Credential{AuthSource: databaseName, Username: user, Password: strings.TrimRight(string(password), "\n")}).
		SetConnectTimeout(3 * time.Second).SetServerSelectionTimeout(3 * time.Second).SetTimeout(4 * time.Second))
	if err != nil {
		return errors.New("MongoDB configuration is invalid")
	}
	defer func() {
		shutdown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = dbClient.Disconnect(shutdown)
	}()
	database := dbClient.Database(databaseName)

	sourceStore := catalogrepositories.NewSource(database)
	publicStore := catalogrepositories.NewPublicStore(database)
	jobsStore := catalogrepositories.NewJobs(database)
	scheduleStore := catalogrepositories.NewSchedule(database)
	capacity := catalogservices.NewOfferCapacity(catalogrepositories.NewOfferCapacity(database))
	if err := capacity.Recover(ctx); err != nil {
		return errors.New("offer capacity recovery failed")
	}
	collectionStore := catalogrepositories.NewCollection(database)
	publicationStore := catalogrepositories.NewPublication(database, nil)
	reviewService := catalogservices.NewReviewService(catalogrepositories.NewReviews(database), publicStore)
	collectionService := catalogservices.NewCollectionService(collectionStore, sourceStore, publicationStore, catalogrepositories.NewDomainAdmission(database)).
		WithJobs(jobsStore, publicStore).WithReviews(reviewService).WithAutoLinker(publicStore)
	discoveryService := catalogservices.NewDiscoveryService(publicStore, jobsStore, sourceStore, catalogrepositories.NewDomainAdmission(database), capacity)

	isWorker := command == "worker" || command == ""
	var transport *catalogservices.JobTransport
	dispatcher := catalogservices.NewJobDispatcher(jobsStore, nil)
	if brokerURL, err := rabbitURL(); err != nil {
		if isWorker {
			return err
		}
		logger.Warn("broker unavailable; the scan saves pending intents for recovery", "reason", err)
	} else if connected, err := catalogservices.DialJobTransport(brokerURL); err != nil {
		if isWorker {
			return fmt.Errorf("broker connection failed: %w", err)
		}
		logger.Warn("broker unavailable; the scan saves pending intents for recovery", "reason", err)
	} else {
		transport = connected
		defer func() { _ = transport.Close() }()
		dispatcher = catalogservices.NewJobDispatcher(jobsStore, transport)
	}
	var alertPublisher monitoringservices.PublicationPublisher
	if transport != nil {
		alertPublisher = transport
	}
	alertRecorder := monitoringservices.NewPublicationEventRecorder(database, alertPublisher)
	reviewService.SetPublicationEventRecorder(alertRecorder)
	collectionService.SetPublicationEventRecorder(alertRecorder)
	alertReconciler := monitoringservices.NewAlertReconciler(database, alertRecorder)

	switch command {
	case "scan-discovery":
		_, err := catalogservices.NewScheduler(scheduleStore, publicStore, jobsStore, dispatcher).ScanDiscovery(ctx)
		return err
	case "scan-offers":
		_, err := catalogservices.NewScheduler(scheduleStore, publicStore, jobsStore, dispatcher).ScanOffers(ctx)
		return err
	case "worker", "":
		worker := &jobWorker{discovery: discoveryService, collection: collectionService, dispatcher: dispatcher, transport: transport, logger: logger, concurrency: workerConcurrency(), alerts: monitoringservices.NewAlertWorker(database, alertReconciler), alertRecovery: alertReconciler}
		return worker.Run(ctx)
	default:
		return fmt.Errorf("unknown command %q", command)
	}
}

func workerConcurrency() int {
	value, err := strconv.Atoi(strings.TrimSpace(os.Getenv("WORKER_CONCURRENCY")))
	if err != nil || value < 1 {
		return 1
	}
	return value
}

func rabbitURL() (string, error) {
	host := strings.TrimSpace(os.Getenv("RABBITMQ_HOST"))
	user := strings.TrimSpace(os.Getenv("RABBITMQ_USERNAME"))
	passwordFile := os.Getenv("RABBITMQ_PASSWORD_FILE")
	if host == "" || user == "" || passwordFile == "" {
		return "", errors.New("RabbitMQ configuration is incomplete")
	}
	password, err := os.ReadFile(passwordFile)
	value := strings.TrimRight(string(password), "\n")
	if err != nil || strings.TrimSpace(value) == "" {
		return "", errors.New("RabbitMQ configuration is incomplete")
	}
	return fmt.Sprintf("amqp://%s:%s@%s/", url.QueryEscape(user), url.QueryEscape(value), host), nil
}

// jobWorker consumes delivered job IDs, recovers saved work every ten seconds,
// and acknowledges each message only after a durable state exists.
type jobWorker struct {
	discovery     *catalogservices.DiscoveryService
	collection    *catalogservices.CollectionService
	dispatcher    *catalogservices.JobDispatcher
	transport     *catalogservices.JobTransport
	logger        *slog.Logger
	concurrency   int
	alerts        publicationAlertHandler
	alertRecovery alertRecoveryHandler
}

type publicationAlertHandler interface {
	HandlePublication(context.Context, string) error
}

type alertRecoveryHandler interface {
	Reconcile(context.Context) error
}

func (w *jobWorker) Run(ctx context.Context) error {
	if _, err := w.dispatcher.RecoverDue(ctx, scanBatch); err != nil {
		w.logger.Warn("initial recovery failed", "reason", err)
	}
	if w.alertRecovery != nil {
		if err := w.alertRecovery.Reconcile(ctx); err != nil {
			w.logger.Warn("initial alert recovery failed", "reason", err)
		}
	}
	ticker := time.NewTicker(recoveryInterval)
	defer ticker.Stop()
	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				if _, err := w.dispatcher.RecoverDue(ctx, scanBatch); err != nil {
					w.logger.Warn("recovery failed", "reason", err)
				}
				if w.alertRecovery != nil {
					if err := w.alertRecovery.Reconcile(ctx); err != nil {
						w.logger.Warn("alert recovery failed", "reason", err)
					}
				}
			}
		}
	}()
	return w.transport.Consume(ctx, w.concurrency, w)
}

// HandleJob runs one delivered reference. A durable failure is acknowledged; a
// transient failure returns the cycle to recovery.
func (w *jobWorker) HandleJob(ctx context.Context, routingKey, jobID string) error {
	var err error
	switch routingKey {
	case catalogservices.JobRoutingDiscovery:
		_, err = w.discovery.Run(ctx, jobID)
	case catalogservices.JobRoutingOffer:
		_, err = w.collection.RunOfferJob(ctx, jobID)
	case catalogservices.JobRoutingPublicationAlert:
		if w.alerts == nil {
			return errors.New("publication alert worker is unavailable")
		}
		return w.alerts.HandlePublication(ctx, jobID)
	default:
		w.logger.Warn("unknown routing key", "routing_key", routingKey)
		return nil
	}
	if err == nil {
		return nil
	}
	if errors.Is(err, catalog.ErrInvalidInput) || errors.Is(err, models.ErrRecordMissing) {
		return nil
	}
	if requeueErr := w.dispatcher.Requeue(ctx, jobID); requeueErr != nil {
		w.logger.Warn("requeue failed", "job_id", jobID, "reason", requeueErr)
	}
	return nil
}
