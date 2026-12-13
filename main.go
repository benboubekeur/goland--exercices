package main

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"sync"
	"sync/atomic"
	"time"
)

var ErrTemporary = errors.New("temporary ERP failure")
var ErrProductNotFound = errors.New("product not found")

type Product struct {
	SKU   string
	Stock int
	Price int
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
	Requests      int64
	Retries       int64
	ActiveWorkers int64
	InFlight      int64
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
func main() {

	stats := &SyncStats{}
	monitorDone := make(chan struct{})
	// M1: Create the global synchronization deadline.
	ctx, cancel := context.WithTimeout(
		context.Background(),
		5*time.Second,
	)
	defer cancel()

	products := []string{
		"IPHONE",
		"SAMSUNG",
		"MACBOOK",
		"UNKNOWN",
		"AIRPODS",
		"WATCH",
	}
	cache := NewProductCache()

	// Simulate previously synchronized inventory.
	cache.Set(Product{
		SKU:   "IPHONE",
		Stock: 30,
		Price: 170000,
	})
	var monitorWG sync.WaitGroup
	monitorWG.Add(1)
	// M2: Create communication channels.
	jobs := make(chan string, 1)
	results := make(chan Result)
	producerDone := make(chan struct{})

	// M3: Initialize and launch two workers.
	var wg sync.WaitGroup
	wg.Add(2)

	var customerWG sync.WaitGroup
	customerWG.Add(3)

	for id := 1; id <= 3; id++ {
		go customer(ctx, id, cache, &customerWG)
	}
	go monitor(stats, monitorDone, &monitorWG)

	go worker(ctx, 1, jobs, results, stats, &wg)
	go worker(ctx, 2, jobs, results, stats, &wg)

	// M4: Launch the producer.
	go producer(ctx, jobs, products, producerDone)

	// M5: Launch the coordinator.
	go coordinator(&wg, results)

	successful, failed, canceled := 0, 0, 0

	// M6: Collect results, even after cancellation.
	for result := range results {

		switch {

		case result.Err == nil:
			successful++

			// Update the shared product cache.
			cache.Set(result.Product)

			fmt.Printf(
				"Updated %s: stock=%d price=%d\n",
				result.SKU,
				result.Product.Stock,
				result.Product.Price,
			)

		case errors.Is(result.Err, context.Canceled),
			errors.Is(result.Err, context.DeadlineExceeded):

			canceled++

			fmt.Printf(
				"Worker %d: %s %v\n",
				result.WorkerID,
				result.SKU,
				result.Err,
			)

		default:
			failed++

			fmt.Printf(
				"Worker %d: %s %v\n",
				result.WorkerID,
				result.SKU,
				result.Err,
			)
		}
	}

	// M7: Confirm producer completion.
	// M7.1: Confirm producer completion.
	<-producerDone

	// M7.2: Request monitor termination.
	close(monitorDone)

	// M7.3: Confirm monitor termination.
	monitorWG.Wait()

	// M7.4: Confirm customer termination.
	customerWG.Wait()

	// Retrieve the final statistics.
	finalStats := stats.Snapshot()

	fmt.Printf("Final statistics: %+v\n", finalStats)

	fmt.Printf("Final cache: %+v\n", cache.Snapshot())

	// M8: Calculate unprocessed products.
	unprocessed := len(products) -
		(successful + failed + canceled)

	// M9: Display final statistics.
	fmt.Println("Successful:", successful)
	fmt.Println("Failed:", failed)
	fmt.Println("Canceled:", canceled)
	fmt.Println("Unprocessed:", unprocessed)
	fmt.Println("Synchronization completed")
}
