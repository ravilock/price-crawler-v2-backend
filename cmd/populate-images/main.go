// Command populate-images fills catalog_offers.image for local demos without
// going through the worker's per-domain rate limit. It fetches each offer page,
// extracts the product image URL, downloads the image, and stores it inline.
//
// Usage (from the backend checkout):
//
//	MONGO_APP_PASSWORD_FILE=../.secrets/mongo-app-password go run ./cmd/populate-images
//
// Set FORCE=1 to refetch offers that already have an image. This is a local
// academic-demo tool; it is not part of the runtime services.
package main

import (
	"context"
	"encoding/base64"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"golang.org/x/net/html"
)

const (
	databaseName  = "price_crawler"
	maxPageBytes  = 2 << 20
	maxImageBytes = 8 << 20
)

type offerRecord struct {
	ID    bson.ObjectID `bson:"_id"`
	URL   string        `bson:"normalized_url"`
	Image *struct {
		SourceURL string `bson:"source_url"`
	} `bson:"image"`
}

type storedImage struct {
	SourceURL   string    `bson:"source_url"`
	ContentType string    `bson:"content_type"`
	DataBase64  string    `bson:"data_base64"`
	FetchedAt   time.Time `bson:"fetched_at"`
}

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Minute)
	defer cancel()

	uri := getenv("MONGO_URI", "mongodb://127.0.0.1:27017/price_crawler")
	username := getenv("MONGO_APP_USERNAME", "price_crawler_app")
	password := readSecret(getenv("MONGO_APP_PASSWORD_FILE", "../.secrets/mongo-app-password"))
	force := os.Getenv("FORCE") == "1"
	concurrency := 10

	client, err := mongo.Connect(options.Client().ApplyURI(uri).
		SetAuth(options.Credential{AuthSource: databaseName, Username: username, Password: password}).
		SetConnectTimeout(5 * time.Second).SetServerSelectionTimeout(5 * time.Second))
	if err != nil {
		fatal("mongo connect", err)
	}
	defer func() { _ = client.Disconnect(context.Background()) }()
	offers := client.Database(databaseName).Collection("catalog_offers")

	cursor, err := offers.Find(ctx, bson.M{})
	if err != nil {
		fatal("find offers", err)
	}
	var list []offerRecord
	if err := cursor.All(ctx, &list); err != nil {
		fatal("decode offers", err)
	}
	fmt.Printf("populate: %d offers, force=%v, concurrency=%d\n", len(list), force, concurrency)

	httpClient := &http.Client{Timeout: 25 * time.Second}
	var updated, skipped, failed int64
	jobs := make(chan offerRecord)
	var wg sync.WaitGroup
	for i := 0; i < concurrency; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for o := range jobs {
				if o.Image != nil && !force {
					atomic.AddInt64(&skipped, 1)
					continue
				}
				image, err := fetchImage(ctx, httpClient, o.URL)
				if err != nil {
					atomic.AddInt64(&failed, 1)
					continue
				}
				if _, err := offers.UpdateOne(ctx, bson.M{"_id": o.ID}, bson.M{"$set": bson.M{"image": image, "updated_at": time.Now().UTC()}}); err != nil {
					atomic.AddInt64(&failed, 1)
					continue
				}
				atomic.AddInt64(&updated, 1)
			}
		}()
	}
	for _, o := range list {
		jobs <- o
	}
	close(jobs)
	wg.Wait()
	fmt.Printf("populate: updated=%d skipped=%d failed=%d\n", updated, skipped, failed)
}

func fetchImage(ctx context.Context, client *http.Client, pageURL string) (storedImage, error) {
	page, err := get(ctx, client, pageURL, maxPageBytes)
	if err != nil {
		return storedImage{}, err
	}
	imageURL := extractImageURL(string(page), pageURL)
	if imageURL == "" {
		return storedImage{}, fmt.Errorf("no image on %s", pageURL)
	}
	data, contentType, err := getImage(ctx, client, imageURL)
	if err != nil {
		return storedImage{}, err
	}
	return storedImage{
		SourceURL:   imageURL,
		ContentType: contentType,
		DataBase64:  base64.StdEncoding.EncodeToString(data),
		FetchedAt:   time.Now().UTC(),
	}, nil
}

func get(ctx context.Context, client *http.Client, raw string, limit int64) ([]byte, error) {
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, raw, nil)
	if err != nil {
		return nil, err
	}
	response, err := client.Do(request)
	if err != nil {
		return nil, err
	}
	defer func() { _ = response.Body.Close() }()
	if response.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("status %d", response.StatusCode)
	}
	data, err := io.ReadAll(io.LimitReader(response.Body, limit+1))
	if err != nil || int64(len(data)) > limit {
		return nil, fmt.Errorf("body too large")
	}
	return data, nil
}

func getImage(ctx context.Context, client *http.Client, raw string) ([]byte, string, error) {
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, raw, nil)
	if err != nil {
		return nil, "", err
	}
	request.Header.Set("Accept", "image/*")
	response, err := client.Do(request)
	if err != nil {
		return nil, "", err
	}
	defer func() { _ = response.Body.Close() }()
	if response.StatusCode != http.StatusOK {
		return nil, "", fmt.Errorf("status %d", response.StatusCode)
	}
	data, err := io.ReadAll(io.LimitReader(response.Body, maxImageBytes+1))
	if err != nil || len(data) == 0 || len(data) > maxImageBytes {
		return nil, "", fmt.Errorf("image too large")
	}
	contentType := strings.ToLower(strings.TrimSpace(strings.Split(http.DetectContentType(data), ";")[0]))
	if contentType != "image/jpeg" && contentType != "image/png" && contentType != "image/webp" {
		declared := strings.ToLower(strings.TrimSpace(strings.Split(response.Header.Get("Content-Type"), ";")[0]))
		if declared != "image/jpeg" && declared != "image/png" && declared != "image/webp" {
			return nil, "", fmt.Errorf("image type %q", contentType)
		}
		contentType = declared
	}
	return data, contentType, nil
}

// extractImageURL reads og:image, itemprop=image, or an itemprop=image <img>.
func extractImageURL(body, base string) string {
	document, err := html.Parse(strings.NewReader(body))
	if err != nil {
		return ""
	}
	baseURL, err := url.Parse(base)
	if err != nil {
		return ""
	}
	found := ""
	var visit func(*html.Node)
	visit = func(node *html.Node) {
		if found != "" {
			return
		}
		if node.Type == html.ElementNode && (node.Data == "meta" || node.Data == "img") {
			property, itemprop, content, source := "", "", "", ""
			for _, attr := range node.Attr {
				switch attr.Key {
				case "property":
					property = attr.Val
				case "itemprop":
					itemprop = attr.Val
				case "content":
					content = attr.Val
				case "src":
					source = attr.Val
				}
			}
			value := content
			if node.Data == "img" {
				value = source
			}
			if value != "" && (property == "og:image" || itemprop == "image") {
				if reference, err := url.Parse(value); err == nil {
					found = baseURL.ResolveReference(reference).String()
				}
			}
		}
		for child := node.FirstChild; child != nil; child = child.NextSibling {
			visit(child)
		}
	}
	visit(document)
	return found
}

func getenv(key, fallback string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return fallback
}

func readSecret(path string) string {
	data, err := os.ReadFile(path)
	if err != nil {
		fatal("read secret", err)
	}
	return strings.TrimRight(string(data), "\n")
}

func fatal(label string, err error) {
	fmt.Fprintf(os.Stderr, "populate-images: %s: %v\n", label, err)
	os.Exit(1)
}
