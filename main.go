package main

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"
)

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

	// F2: Simulate ERP response time.
	timer := time.NewTimer(500 * time.Millisecond)
	defer timer.Stop()

	// F3: Wait for the response or cancellation.
	select {
	case <-ctx.Done():
		return Product{}, ctx.Err()

	case <-timer.C:
	}

	// F4: Check cancellation before proceeding.
	if err := ctx.Err(); err != nil {
		return Product{}, err
	}

	// F5: Retrieve the product.
	product, ok := products[sku]

	if !ok {
		return Product{}, errors.New("product not found")
	}

	return product, nil
}

func producer(
	ctx context.Context,
	jobs chan<- string,
	products []string,
	done chan<- struct{},
) {

	// P1: Register cleanup.
	// LIFO: jobs closes first, then done.
	defer close(done)
	defer close(jobs)

	for _, sku := range products {

		// P2: Check cancellation before sending.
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

	// P4: Return and execute deferred cleanup.
}

func worker(
	ctx context.Context,
	id int,
	jobs <-chan string,
	results chan<- Result,
	wg *sync.WaitGroup,
) {

	// W1: Register worker completion.
	defer wg.Done()

	for {

		// W2: Stop if the context is cancelled.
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

			// W4: Fetch product information.
			product, err := fetchProduct(ctx, sku)

			// W5: Send exactly one result per received job.
			results <- Result{
				WorkerID: id,
				SKU:      sku,
				Product:  product,
				Err:      err,
			}
		}
	}
}

func coordinator(
	wg *sync.WaitGroup,
	results chan<- Result,
) {

	// C1: Wait for all workers to finish.
	wg.Wait()

	// C2: No more results can be sent.
	close(results)
}

func main() {

	// M1: Create the global synchronization timeout.
	ctx, cancel := context.WithTimeout(
		context.Background(),
		750*time.Millisecond,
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

	// M2: Create communication channels.
	jobs := make(chan string, 1)
	results := make(chan Result)
	producerDone := make(chan struct{})

	// M3: Initialize and launch workers.
	var wg sync.WaitGroup
	wg.Add(2)

	go worker(ctx, 1, jobs, results, &wg)
	go worker(ctx, 2, jobs, results, &wg)

	// M4: Launch the producer.
	go producer(ctx, jobs, products, producerDone)

	// M5: Launch the completion coordinator.
	go coordinator(&wg, results)

	successful := 0
	failed := 0
	canceled := 0

	// M6: Collect results, even after cancellation.
	for result := range results {

		switch {

		case result.Err == nil:
			successful++

			fmt.Printf(
				"Worker %d: %s stock=%d price=%d\n",
				result.WorkerID,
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
	<-producerDone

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
