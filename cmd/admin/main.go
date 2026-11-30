// Command admin runs database maintenance and reads instance inventory over HTTP.
package main

import (
	"log"
	"os"
)

func main() {
	if err := runAdminCLI(os.Args[1:], os.Stdout, os.Stderr); err != nil {
		log.Fatal(err)
	}
}
