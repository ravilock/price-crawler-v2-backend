package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	cataloghandlers "github.com/ravilock/price-crawler-v2-backend/internal/catalog/handlers"
	catalogrepositories "github.com/ravilock/price-crawler-v2-backend/internal/catalog/repositories"
	catalogservices "github.com/ravilock/price-crawler-v2-backend/internal/catalog/services"
	"github.com/ravilock/price-crawler-v2-backend/internal/httpapi"
	"github.com/ravilock/price-crawler-v2-backend/internal/identity"
	"github.com/ravilock/price-crawler-v2-backend/internal/monitoring/handlers"
	"github.com/ravilock/price-crawler-v2-backend/internal/monitoring/repositories"
	"github.com/ravilock/price-crawler-v2-backend/internal/monitoring/services"
	profilerepositories "github.com/ravilock/price-crawler-v2-backend/internal/profile/repositories"
	profileservices "github.com/ravilock/price-crawler-v2-backend/internal/profile/services"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

const databaseName = "price_crawler"

// @title Price Crawler API
// @version 1.0
// @description Local profile, monitoring, catalog, and comparison API.
// @description Public catalog reads need no credential.
// @description Protected routes require Authorization: Bearer followed by an access token.
// @securityDefinitions.apikey BearerAuth
// @in header
// @name Authorization
func main() {
	if len(os.Args) == 2 && os.Args[1] == "-healthcheck" {
		client := http.Client{Timeout: 5 * time.Second}
		resp, err := client.Get("http://127.0.0.1:8080/readyz/public")
		if err != nil {
			os.Exit(1)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			os.Exit(1)
		}
		return
	}

	logger := slog.New(slog.NewJSONHandler(os.Stderr, nil))
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	if err := run(ctx, logger); err != nil {
		logger.Error("API stopped", "reason", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, logger *slog.Logger) error {
	mongoURI, user := os.Getenv("MONGO_URI"), os.Getenv("MONGO_APP_USERNAME")
	password, err := os.ReadFile(os.Getenv("MONGO_APP_PASSWORD_FILE"))
	if err != nil || mongoURI == "" || user == "" || strings.TrimRight(string(password), "\n") == "" {
		return errors.New("MongoDB application configuration is incomplete")
	}
	dbClient, err := mongo.Connect(options.Client().ApplyURI(mongoURI).
		SetAuth(options.Credential{AuthSource: databaseName, Username: user, Password: strings.TrimRight(string(password), "\n")}).
		SetConnectTimeout(3 * time.Second).SetServerSelectionTimeout(3 * time.Second).SetTimeout(4 * time.Second))
	if err != nil {
		return errors.New("MongoDB application configuration is invalid")
	}
	defer func() {
		shutdown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = dbClient.Disconnect(shutdown)
	}()

	issuer := os.Getenv("OIDC_ISSUER")
	internalRealm := os.Getenv("OIDC_INTERNAL_REALM_URL")
	audience := os.Getenv("OIDC_AUDIENCE")
	if !validRealmURL(issuer) || !validRealmURL(internalRealm) || strings.TrimSpace(audience) == "" {
		return errors.New("OIDC realm or audience configuration is invalid")
	}
	identityClient := &http.Client{
		Timeout:       3 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	verifier := identity.NewVerifier(identityClient, issuer, audience, internalRealm+identity.JWKSPath)
	database := dbClient.Database(databaseName)
	publicProbe := func(ctx context.Context) error {
		required := []string{"product_identities", "catalog_sources", "catalog_offers", "price_observations", "offer_publications"}
		names, err := database.ListCollectionNames(ctx, bson.D{{Key: "name", Value: bson.D{{Key: "$in", Value: required}}}},
			options.ListCollections().SetAuthorizedCollections(true))
		if err != nil || len(names) != len(required) {
			return errors.New("public catalog storage unavailable")
		}
		return nil
	}
	probe := func(ctx context.Context) error {
		if err := publicProbe(ctx); err != nil {
			return err
		}
		required := []string{
			"user_profiles", "product_identities", "monitorings",
			"alert_rules", "alert_notifications", "alert_publication_events",
			"interest_groups", "interest_group_items", "monitoring_audit",
			"catalog_change_audit",
		}
		names, err := database.ListCollectionNames(ctx, bson.D{{Key: "name", Value: bson.D{{Key: "$in", Value: required}}}},
			options.ListCollections().SetAuthorizedCollections(true))
		if err != nil || len(names) != len(required) {
			return errors.New("MongoDB account or required collections unavailable")
		}
		if err := checkDiscovery(ctx, identityClient, issuer, internalRealm); err != nil {
			return err
		}
		return verifier.CheckKeys(ctx)
	}
	router := httpapi.New(probe, logger)
	httpapi.RegisterPublicReadiness(router, publicProbe, logger)
	publicHandler := cataloghandlers.NewPublic(catalogservices.NewPublic(catalogrepositories.NewPublicStore(database)))
	httpapi.RegisterPublicCatalogHandler(router, publicHandler)
	profiles := profileservices.New(profilerepositories.NewStore(database))
	publicStore := catalogrepositories.NewPublicStore(database)
	sourceStore := catalogrepositories.NewSource(database)
	capacity := catalogservices.NewOfferCapacity(catalogrepositories.NewOfferCapacity(database))
	if err := capacity.Recover(ctx); err != nil {
		return errors.New("offer capacity recovery failed")
	}
	operatorHandler := cataloghandlers.NewOperatorProducts(catalogservices.NewOperator(publicStore, capacity))
	collectionStore := catalogrepositories.NewCollection(database)
	publicationStore := catalogrepositories.NewPublication(database, nil)
	jobsStore := catalogrepositories.NewJobs(database)
	reviewService := catalogservices.NewReviewService(catalogrepositories.NewReviews(database), publicStore)
	collectionService := catalogservices.NewCollectionService(collectionStore, sourceStore, publicationStore, catalogrepositories.NewDomainAdmission(database)).WithJobs(jobsStore, publicStore).WithReviews(reviewService)
	collectionHandler := cataloghandlers.NewOperatorCollections(collectionService)
	discoveryService := catalogservices.NewDiscoveryService(publicStore, jobsStore, sourceStore, catalogrepositories.NewDomainAdmission(database), capacity)
	discoveryHandler := cataloghandlers.NewDiscovery(discoveryService)
	dispatcher := catalogservices.NewJobDispatcher(jobsStore, nil)
	var alertPublisher services.PublicationPublisher
	if brokerURL, ok := rabbitURL(); ok {
		transport, err := catalogservices.DialJobTransport(brokerURL)
		if err != nil {
			logger.Warn("broker unavailable; manual jobs await worker recovery", "reason", err)
		} else {
			defer func() { _ = transport.Close() }()
			dispatcher = catalogservices.NewJobDispatcher(jobsStore, transport)
			alertPublisher = transport
		}
	}
	alertRecorder := services.NewPublicationEventRecorder(database, alertPublisher)
	reviewService.SetPublicationEventRecorder(alertRecorder)
	collectionService.SetPublicationEventRecorder(alertRecorder)
	jobService := catalogservices.NewJobService(jobsStore, publicStore, capacity, dispatcher)
	jobHandler := cataloghandlers.NewJobs(jobService)
	reviewHandler := cataloghandlers.NewReviews(reviewService)
	httpapi.RegisterOperatorProductsHandler(router, operatorHandler, verifier.Verify, profiles, logger)
	httpapi.RegisterOperatorCollectionsHandler(router, collectionHandler, verifier.Verify, profiles, logger)
	httpapi.RegisterOperatorDiscoveryHandler(router, discoveryHandler, verifier.Verify, profiles, logger)
	httpapi.RegisterOperatorJobsHandler(router, jobHandler, verifier.Verify, profiles, logger)
	httpapi.RegisterOperatorReviewsHandler(router, reviewHandler, verifier.Verify, profiles, logger)
	httpapi.RegisterProfileEndpoints(router, verifier.Verify, profiles, logger)
	monitoringService := services.New(repositories.NewStore(database))
	monitoringHandler := handlers.NewMonitoringHandler(monitoringService, logger)
	httpapi.RegisterMonitoringEndpoints(router, verifier.Verify, profiles, monitoringHandler, logger)
	monitoringStore := repositories.NewStore(database)
	ruleService := services.NewRuleService(monitoringStore, services.NewEvaluator(services.SystemClock{}), services.NewDeliveryChannel(monitoringStore))
	ruleHandler := handlers.NewRuleHandler(ruleService, logger)
	httpapi.RegisterRuleEndpoints(router, verifier.Verify, profiles, ruleHandler, logger)
	notificationService := services.NewNotificationService(monitoringStore)
	notificationHandler := handlers.NewNotificationHandler(notificationService, logger)
	httpapi.RegisterNotificationEndpoints(router, verifier.Verify, profiles, notificationHandler, logger)
	groupService := services.NewGroupService(repositories.NewGroupRepository(database))
	groupHandler := handlers.NewGroupHandler(groupService, logger)
	httpapi.RegisterGroupEndpoints(router, verifier.Verify, profiles, groupHandler, logger)
	server := &http.Server{
		Addr: ":8080", Handler: router,
		ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 10 * time.Second,
		WriteTimeout: 10 * time.Second, IdleTimeout: 60 * time.Second,
	}
	done := make(chan error, 1)
	go func() { done <- server.ListenAndServe() }()
	select {
	case err := <-done:
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return errors.New("HTTP listener failed")
	case <-ctx.Done():
		shutdown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		return server.Shutdown(shutdown)
	}
}

// rabbitURL builds the broker URL from the local configuration. A missing
// setting leaves manual jobs for the worker recovery scan.
func rabbitURL() (string, bool) {
	host := strings.TrimSpace(os.Getenv("RABBITMQ_HOST"))
	user := strings.TrimSpace(os.Getenv("RABBITMQ_USERNAME"))
	passwordFile := os.Getenv("RABBITMQ_PASSWORD_FILE")
	if host == "" || user == "" || passwordFile == "" {
		return "", false
	}
	password, err := os.ReadFile(passwordFile)
	value := strings.TrimRight(string(password), "\n")
	if err != nil || strings.TrimSpace(value) == "" {
		return "", false
	}
	return fmt.Sprintf("amqp://%s:%s@%s/", url.QueryEscape(user), url.QueryEscape(value), host), true
}

func validRealmURL(value string) bool {
	u, err := url.Parse(value)
	return err == nil && (u.Scheme == "http" || u.Scheme == "https") && u.Hostname() != "" &&
		u.User == nil && u.RawQuery == "" && u.Fragment == "" && strings.HasPrefix(u.Path, "/realms/") &&
		strings.Count(u.Path, "/") == 2 && !strings.HasSuffix(u.Path, "/")
}

func checkDiscovery(ctx context.Context, client *http.Client, issuer, internalRealm string) error {
	var discovery struct {
		Issuer string `json:"issuer"`
		JWKS   string `json:"jwks_uri"`
	}
	if err := fetchJSON(ctx, client, internalRealm+"/.well-known/openid-configuration", &discovery); err != nil ||
		discovery.Issuer != issuer || discovery.JWKS != issuer+identity.JWKSPath {
		return errors.New("OIDC discovery unavailable or configuration differs")
	}
	return nil
}

func fetchJSON(ctx context.Context, client *http.Client, endpoint string, target any) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return err
	}
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("identity HTTP status %d", resp.StatusCode)
	}
	return json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(target)
}
