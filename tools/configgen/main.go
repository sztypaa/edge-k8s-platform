// configgen reads a YAML or JSON description of the deployment, fills in every
// missing mode and parameter with the defaults used by the code, validates the result
// and generates env files, systemd units, build.sh, deploy.sh and bench.env.
//
// Run from the repository root:
//
//	go run ./tools/configgen -config deploy/config.yaml
package main

import (
	"flag"
	"fmt"
	"log"
	"os"
)

func main() {
	configPath := flag.String("config", "deploy/config.yaml", "YAML or JSON deployment config")
	outDir := flag.String("out", "deploy/generated", "output folder")
	checkOnly := flag.Bool("check", false, "only validate the config, do not write files")
	flag.Parse()

	if _, err := os.Stat("go.mod"); err != nil {
		log.Fatal("[FATAL] Run configgen from the repository root (go.mod not found)")
	}

	data, err := os.ReadFile(*configPath)
	if err != nil {
		log.Fatalf("[FATAL] %v", err)
	}
	cfg, err := Load(data)
	if err != nil {
		log.Fatalf("[FATAL] %s: %v", *configPath, err)
	}

	errs, warns := cfg.Validate()
	for _, w := range warns {
		log.Printf("[WARN] %s", w)
	}
	if len(errs) > 0 {
		for _, e := range errs {
			log.Printf("[ERROR] %s", e)
		}
		log.Fatalf("[FATAL] %s has %d errors, nothing was generated", *configPath, len(errs))
	}

	for _, cl := range cfg.Clusters {
		fmt.Printf("%-10s %-14s %s\n", cl.ID, cl.Mode, cl.Arch)
	}
	if cfg.NeedsDispatcher() {
		fmt.Printf("%-10s %-14s %s\n", "dispatcher", cfg.Dispatcher.Strategy, cfg.Dispatcher.Arch)
	}
	if *checkOnly {
		fmt.Println("config OK")
		return
	}

	files, err := Generate(cfg, *configPath, ".", *outDir)
	if err != nil {
		log.Fatalf("[FATAL] %v", err)
	}
	fmt.Printf("\nGenerated in %s:\n", *outDir)
	for _, f := range files {
		fmt.Println("  " + f)
	}
	fmt.Printf("\nNext: bash %s/build.sh\n", *outDir)
	fmt.Printf("then: SSH_PASS=<password> bash %s/deploy.sh\n", *outDir)
}
