package main

import (
	"context"
	"errors"
	"fmt"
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

func main() {

	// M1: Create the request context.
	ctx, cancel := context.WithTimeout(
		context.Background(),
		100*time.Millisecond,
	)
	defer cancel()

	// M2: Retrieve product information.
	product, err := fetchProduct(ctx, "IPHONE")

	// M3: Handle the error.
	if err != nil {
		fmt.Println(err)
		return
	}

	// M4: Display the product.
	fmt.Printf("%+v\n", product)
}
