package main

import (
	"fmt"
	"os"
)

func usage() {
	fmt.Fprintf(os.Stderr, "Usage: honeycomb <command>\n\nCommands:\n  up      Start the substrate services\n  down    Stop the substrate services\n  status  Show substrate service status\n")
}

func main() {
	if len(os.Args) < 2 {
		usage()
		os.Exit(1)
	}

	switch os.Args[1] {
	case "up":
		fmt.Println("honeycomb up: not yet implemented")
	case "down":
		fmt.Println("honeycomb down: not yet implemented")
	case "status":
		fmt.Println("honeycomb status: not yet implemented")
	default:
		fmt.Fprintf(os.Stderr, "unknown command: %s\n", os.Args[1])
		usage()
		os.Exit(1)
	}
}
