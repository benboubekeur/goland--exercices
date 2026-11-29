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

func worker(
	ctx context.Context,
	id int,
	jobs <-chan string,
	wg *sync.WaitGroup,
) {
	defer wg.Done()

	for {
		select {
		case <-ctx.Done():
			return
		case sku, ok := <-jobs:
			if !ok {
				return
			}

			p, err := fetchProduct(ctx, sku)

			if err != nil {
				fmt.Printf("Worker %v: %v %v\n", id, sku, err)
				continue
			}
			fmt.Printf("Worker %v: %v stock=%v price=%v\n", id, sku, p.Stock, p.Price)

		}
	}
}

func main() {
	ctx := context.Background()

	products := []string{
		"IPHONE",
		"SAMSUNG",
		"MACBOOK",
		"UNKNOWN",
	}

	// M1: Create the jobs channel.
	jobs := make(chan string, 1)

	// M2: Initialize the WaitGroup.
	wg := new(sync.WaitGroup)

	wg.Add(2)

	// M3: Launch two workers.
	go worker(ctx, 1, jobs, wg)
	go worker(ctx, 2, jobs, wg)
	// M4: Submit products to the channel.

	for _, product := range products {
		jobs <- product
	}

	// M5: Close the jobs channel.
	close(jobs)

	// M6: Wait for workers to finish.
	wg.Wait()

	// M7: Display the completion message.
	fmt.Println("Synchronization completed")
}
