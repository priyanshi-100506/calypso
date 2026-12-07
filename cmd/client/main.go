package main

import (
	"flag"
	"fmt"
	"log"

	"calypso/node"
)

func main() {
	dbPath := flag.String("db", "calypso.db", "path to node database")
	op := flag.String("op", "get", "operation: put or get")
	key := flag.String("key", "", "key")
	val := flag.String("val", "", "value (for put)")
	flag.Parse()

	if *key == "" {
		log.Fatal("-key is required")
	}

	n, err := node.NewFileBackedNode("cli", *dbPath)
	if err != nil {
		log.Fatalf("open node: %v", err)
	}
	defer n.Close()

	switch *op {
	case "put":
		if err := n.Put(*key, *val); err != nil {
			log.Fatalf("put: %v", err)
		}
		fmt.Printf("OK %s=%s\n", *key, *val)
	case "get":
		v, ok := n.Get(*key)
		if !ok {
			fmt.Println("NOT_FOUND")
			return
		}
		fmt.Println(v)
	default:
		log.Fatalf("unknown op %q", *op)
	}
}
