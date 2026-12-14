package main

import (
	"encoding/json"
	"fmt"
	"log"
	"net/http"
)

import (
	"context"
	"errors"
	"maps"
	"sync"
	"sync/atomic"
	"time"
)

var ErrTemporary = errors.New("temporary ERP failure")
var ErrProductNotFound = errors.New("product not found")

type Product struct {
	SKU   string `json:"sku"`
	Stock int    `json:"stock"`
	Price int    `json:"price"`
}

type Result struct {
	WorkerID int
	SKU      string
	Product  Product
	Err      error
}

func fetchProduct(
	ctx context.Context,
	sku string,
	attempt int,
) (Product, error) {

	// F1: Define simulated ERP data.
	products := map[string]Product{
		"IPHONE": {
			SKU:   "IPHONE",
			Stock: 45,
			Price: 180000,
		},
		"SAMSUNG": {
			SKU:   "SAMSUNG",
			Stock: 20,
			Price: 150000,
		},
		"MACBOOK": {
			SKU:   "MACBOOK",
			Stock: 12,
			Price: 250000,
		},
	}

	// F2: Simulate a cancellable ERP request.
	if err := waitWithContext(
		ctx,
		500*time.Millisecond,
	); err != nil {
		return Product{}, err
	}

	// F3: Simulate temporary failures.
	if (sku == "IPHONE" && attempt < 3) || sku == "AIRPODS" {
		return Product{}, fmt.Errorf(
			"HTTP 503: %w",
			ErrTemporary,
		)
	}

	// F4: Retrieve the product.
	product, ok := products[sku]

	if !ok {
		return Product{}, fmt.Errorf(
			"HTTP 404: %w",
			ErrProductNotFound,
		)
	}

	return product, nil
}

func waitWithContext(
	ctx context.Context,
	delay time.Duration,
) error {

	// D1: Create the timer and register cleanup.
	timer := time.NewTimer(delay)
	defer timer.Stop()

	// D2: Wait for either event.
	select {
	case <-ctx.Done():
	case <-timer.C:
	}

	// D3: Return the current cancellation status.
	return ctx.Err()
}

func fetchWithRetry(
	ctx context.Context,
	sku string,
	stats *SyncStats,
) (Product, error) {

	const maxAttempts = 3
	delay := 200 * time.Millisecond

	for attempt := 1; attempt <= maxAttempts; attempt++ {

		// R1: Check cancellation before each attempt.
		if err := ctx.Err(); err != nil {
			return Product{}, err
		}

		// R2.1: Record the beginning of an ERP attempt.
		stats.BeginRequest(attempt)

		// R2.2: Execute the ERP request.
		product, err := fetchProduct(ctx, sku, attempt)

		// R2.3: Record request completion.
		stats.EndRequest()

		// R3: Return immediately on success.
		if err == nil {
			return product, nil
		}

		// R4: Retry only temporary errors.
		if !errors.Is(err, ErrTemporary) {
			return Product{}, err
		}

		// R5: Preserve the last error when attempts
		// are exhausted.
		if attempt == maxAttempts {
			return Product{}, fmt.Errorf(
				"retry attempts exhausted (%d): %w",
				attempt,
				err,
			)
		}

		fmt.Printf(
			"%s: attempt %d failed, retrying in %v\n",
			sku,
			attempt,
			delay,
		)

		// R6: Wait before retrying.
		if err := waitWithContext(ctx, delay); err != nil {
			return Product{}, err
		}

		// R7: Apply exponential backoff.
		delay *= 2
	}

	return Product{}, errors.New("unexpected retry state")
}

func producer(
	ctx context.Context,
	jobs chan<- string,
	products []string,
	done chan<- struct{},
) {

	// P1: Close jobs first, then signal completion.
	// Deferred functions execute in reverse order.
	defer close(done)
	defer close(jobs)

	for _, sku := range products {

		// P2: Stop submitting if cancelled.
		if ctx.Err() != nil {
			return
		}

		// P3: Submit a job or observe cancellation.
		select {
		case <-ctx.Done():
			return

		case jobs <- sku:
		}
	}
}

func worker(
	ctx context.Context,
	id int,
	jobs <-chan string,
	results chan<- Result,
	stats *SyncStats,
	wg *sync.WaitGroup,
) {

	// W1: Register worker completion.
	defer wg.Done()

	for {

		// W2: Check cancellation before receiving.
		if ctx.Err() != nil {
			return
		}

		// W3: Receive a job or observe cancellation.
		select {
		case <-ctx.Done():
			return

		case sku, ok := <-jobs:

			if !ok {
				return
			}

			// W4.1: Worker becomes busy.
			stats.BeginJob()

			// W4.2: Fetch the product, including retries.
			product, err := fetchWithRetry(ctx, sku, stats)

			// W5: Send exactly one final result.
			results <- Result{
				WorkerID: id,
				SKU:      sku,
				Product:  product,
				Err:      err,
			}
			// W6: Worker is no longer assigned to this job.
			stats.EndJob()
		}
	}
}
func monitor(
	stats *SyncStats,
	done <-chan struct{},
	wg *sync.WaitGroup,
) {
	// L1: Register goroutine completion.
	defer wg.Done()

	// L2: Create a ticker.
	ticker := time.NewTicker(250 * time.Millisecond)
	defer ticker.Stop()

	for {
		select {

		case <-done:
			return

		case <-ticker.C:

			fmt.Printf("[Monitor] %+v\n", stats.Snapshot())
		}
	}
}

func coordinator(
	wg *sync.WaitGroup,
	results chan<- Result,
) {

	// C1: Wait for all workers.
	wg.Wait()

	// C2: Close results after all sends are complete.
	close(results)
}

type ProductCache struct {
	mu       sync.RWMutex
	products map[string]Product
}

func NewProductCache() *ProductCache {

	// C1: Initialize the products map.
	productCache := &ProductCache{
		products: make(map[string]Product),
	}

	// C2: Return a pointer to ProductCache.
	return productCache
}

func (c *ProductCache) Get(sku string) (Product, bool) {

	// G1: Acquire a read lock.
	c.mu.RLock()

	// G2: Register lock release.
	defer c.mu.RUnlock()

	// G3: Retrieve and return the product.
	product, ok := c.products[sku]

	return product, ok
}

type SyncStats struct {
	requests      atomic.Int64
	retries       atomic.Int64
	activeWorkers atomic.Int64
	inFlight      atomic.Int64
}

type StatsSnapshot struct {
	Requests      int64 `json:"requests"`
	Retries       int64 `json:"retries"`
	ActiveWorkers int64 `json:"active_workers"`
	InFlight      int64 `json:"in_flight"`
}

func (c *ProductCache) Set(product Product) {

	// S1: Acquire an exclusive write lock.
	c.mu.Lock()
	// S2: Register lock release.
	defer c.mu.Unlock()

	// S3: Insert or update the product.
	c.products[product.SKU] = product
}

func (c *ProductCache) Snapshot() map[string]Product {
	c.mu.RLock()
	defer c.mu.RUnlock()

	return maps.Clone(c.products)
}

func customer(
	ctx context.Context,
	id int,
	cache *ProductCache,
	wg *sync.WaitGroup,
) {
	// U1: Register customer completion.
	defer wg.Done()

	delay := 300 * time.Millisecond

	for range 10 {

		// U2: Check context cancellation.

		if ctx.Err() != nil {
			return
		}

		// U3: Retrieve IPHONE from the cache.
		iphone, ok := cache.Get("IPHONE")

		// U4: Print the retrieved stock and price.
		if ok {
			fmt.Printf("Cusomer %v stock %v price %v \n", id, iphone.Stock, iphone.Price)
		}

		// U5: Wait 300ms using waitWithContext().
		if err := waitWithContext(ctx, delay); err != nil {
			return
		}
	}
}

func (s *SyncStats) BeginRequest(attempt int) {

	// S1: Increment total requests.
	s.requests.Add(1)

	// S2: Increment retries if attempt > 1.
	if attempt > 1 {
		s.retries.Add(1)
	}
	s.inFlight.Add(1)
	// S3: Increment in-flight requests.
}

func (s *SyncStats) EndRequest() {
	s.inFlight.Add(-1)
	// S4: Decrement in-flight requests.
}
func (s *SyncStats) BeginJob() {

	// S5: Increment active workers.
	s.activeWorkers.Add(1)
}

func (s *SyncStats) EndJob() {

	// S6: Decrement active workers.
	s.activeWorkers.Add(-1)
}
func (s *SyncStats) Snapshot() StatsSnapshot {

	// S7: Read each atomic counter using Load().
	return StatsSnapshot{
		Requests:      s.requests.Load(),
		Retries:       s.retries.Load(),
		ActiveWorkers: s.activeWorkers.Load(),
		InFlight:      s.inFlight.Load(),
	}
}

type API struct {
	cache *ProductCache
	stats *SyncStats
}

func NewAPI(
	cache *ProductCache,
	stats *SyncStats,
) *API {
	return &API{
		cache: cache,
		stats: stats,
	}
}

func (a *API) Health(
	w http.ResponseWriter,
	r *http.Request,
) {
	w.Header().Set("Content-Type", "application/json")

	json.NewEncoder(w).Encode(map[string]string{
		"status": "ok",
	})
}
func (a *API) GetProduct(
	w http.ResponseWriter,
	r *http.Request,
) {

	// H1: Extract the SKU from the URL.
	sku := r.PathValue("sku")

	// H2: Retrieve product from the cache.
	product, ok := a.cache.Get(sku)

	// H3: Set the response content type.
	w.Header().Set(
		"Content-Type",
		"application/json",
	)

	// H4: Handle missing products.
	if !ok {
		w.WriteHeader(http.StatusNotFound)

		json.NewEncoder(w).Encode(
			map[string]string{
				"error": "product not found",
			},
		)

		return
	}

	// H5: Return the product as JSON.
	json.NewEncoder(w).Encode(product)
}

func (a *API) GetProducts(
	w http.ResponseWriter,
	r *http.Request,
) {
	// H1: Retrieve an independent snapshot.
	productsSnapshot := a.cache.Snapshot()

	// H2: Initialize an empty slice with reserved capacity.
	products := make([]Product, 0, len(productsSnapshot))

	// H3: Populate the slice.
	for _, product := range productsSnapshot {
		products = append(products, product)
	}

	// H4: Return JSON.
	w.Header().Set("Content-Type", "application/json")

	json.NewEncoder(w).Encode(products)
}

func (a *API) GetStats(
	w http.ResponseWriter,
	r *http.Request,
) {
	// H1: Safely read atomic counters.
	stats := a.stats.Snapshot()

	// H2: Return JSON.
	w.Header().Set("Content-Type", "application/json")

	json.NewEncoder(w).Encode(stats)
}
func main() {

	// M1: Initialize shared dependencies.
	cache := NewProductCache()
	stats := &SyncStats{}

	// M2: Seed the cache.
	cache.Set(Product{
		SKU:   "IPHONE",
		Stock: 30,
		Price: 170000,
	})

	cache.Set(Product{
		SKU:   "SAMSUNG",
		Stock: 20,
		Price: 150000,
	})

	// M3: Initialize the API.
	api := NewAPI(cache, stats)

	// M4: Register routes.
	mux := http.NewServeMux()

	mux.HandleFunc("GET /health", api.Health)

	mux.HandleFunc("GET /products", api.GetProducts)

	mux.HandleFunc(
		"GET /products/{sku}",
		api.GetProduct,
	)

	mux.HandleFunc("GET /stats", api.GetStats)

	// M5: Start the HTTP server.
	log.Println("Server running on port 8080")

	log.Fatal(
		http.ListenAndServe(":8080", mux),
	)
}
