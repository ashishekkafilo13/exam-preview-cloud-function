package main

import (
	"log"
	"os"

	// Blank import to register the Cloud Function entrypoints.
	_ "github.com/ashishekka/pdf-preview-function"

	"github.com/GoogleCloudPlatform/functions-framework-go/funcframework"
)

func main() {
	port := os.Getenv("PORT")
	if port == "" {
		port = "8080"
	}

	log.Printf("Starting function server on port %s", port)
	if err := funcframework.Start(port); err != nil {
		log.Fatalf("funcframework.Start: %v", err)
	}
}
