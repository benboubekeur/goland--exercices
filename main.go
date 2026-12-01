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

func fetchProduct(
	ctx context.Context,
	sku string,
) (Product, error) {

	// 1. Define available products.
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

	// 2. Create a timer to simulate ERP latency.
	timer := time.NewTimer(500 * time.Millisecond)
	defer timer.Stop()

	// 3. Wait for either cancellation or the ERP response.
	select {
	case <-ctx.Done():
		return Product{}, ctx.Err()

	case <-timer.C:
		// ERP responded. Continue execution.
	}

	// 4. Retrieve the product.
	product, ok := products[sku]

	// 5. Check whether the product exists.
	if !ok {
		return Product{}, errors.New("product not found")
	}

	// 6. Return the product.
	return product, nil
}

type Result struct {
	WorkerID int
	SKU      string
	Product  Product
	Err      error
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
	// W2: Receive jobs.
	for {
		select {
		case <-ctx.Done():
			return
		case sku, ok := <-jobs:
			if !ok {
				return
			}
			product, err := fetchProduct(ctx, sku)

			if err != nil {
				results <- Result{
					WorkerID: id,
					SKU:      sku,
					Product:  Product{},
					Err:      err,
				}
				continue
			}

			results <- Result{
				WorkerID: id,
				SKU:      sku,
				Product: Product{
					SKU:   product.SKU,
					Stock: product.Stock,
					Price: product.Price,
				},
				Err: nil,
			}
		}
	}
	// W3: Fetch product information.

	// W4: Send the result.
}

func main() {
	ctx := context.Background()

	products := []string{
		"IPHONE",
		"SAMSUNG",
		"MACBOOK",
		"UNKNOWN",
	}

	// M1: Create channels.
	jobs := make(chan string, 1)

	results := make(chan Result)

	// M2: Initialize the WaitGroup.
	wg := new(sync.WaitGroup)

	wg.Add(2)
	// M3: Launch two workers.
	go worker(ctx, 1, jobs, results, wg)
	go worker(ctx, 2, jobs, results, wg)

	// M4: Launch the producer goroutine.
	go producer(jobs, products)
	// M5: Launch the coordinator goroutine.
	go coordinator(wg, results)

	successful := 0
	failed := 0

	// M6: Collect and process results.
	for result := range results {
		if result.Err == nil {
			successful++
			fmt.Printf("Worker %v: %v stock=%v price=%v\n", result.WorkerID, result.SKU, result.Product.Stock, result.Product.Price)
			continue
		}
		failed++
		fmt.Printf("Worker %v: %v %v\n", result.WorkerID, result.SKU, result.Err)

	}
	// M7: Display final statistics.
	fmt.Println("Successful:", successful)
	fmt.Println("Failed:", failed)
	fmt.Println("Synchronization completed")
}

func coordinator(
	wg *sync.WaitGroup,
	results chan<- Result,
) {
	wg.Wait()
	close(results)
}

func producer(
	jobs chan<- string,
	products []string,
) {
	defer close(jobs)

	for _, product := range products {
		jobs <- product
	}
}
