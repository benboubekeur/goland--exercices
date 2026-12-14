package main

import "testing"

func TestProductCacheSetAndGet(t *testing.T) {

	// T1: Arrange.
	cache := NewProductCache()

	expected := Product{
		SKU:   "IPHONE",
		Stock: 45,
		Price: 180000,
	}

	// T2: Act.
	cache.Set(expected)

	actual, ok := cache.Get("IPHONE")

	// T3: Assert that the product exists.
	if !ok {
		t.Fatal("expected IPHONE to exist")
	}

	// T4: Assert that the product is correct.
	if actual != expected {
		t.Errorf(
			"expected %+v, got %+v",
			expected,
			actual,
		)
	}
}

func TestSnapshotIsolation(t *testing.T) {

	// T1: Arrange.
	cache := NewProductCache()

	expected := Product{
		SKU:   "IPHONE",
		Stock: 30,
		Price: 180000,
	}

	cache.Set(expected)

	// T3: Retrieve a snapshot.
	snapshot := cache.Snapshot()

	// T4: Modify IPHONE in the snapshot.
	snapshot["IPHONE"] = Product{
		SKU:   "IPHONE",
		Stock: 10,
		Price: 180000,
	}

	// T5: Retrieve IPHONE from the original cache.
	actual, ok := cache.Get("IPHONE")
	// T3: Assert that the product exists.
	if !ok {
		t.Fatal("expected IPHONE to exist")
	}

	// T6: Assert that its stock remains 30.
	if actual.Stock != expected.Stock {
		t.Errorf(
			"expected %+v, got %+v",
			expected,
			actual,
		)
	}
}
