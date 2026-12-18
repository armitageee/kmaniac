package main

import (
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"strings"

	"github.com/armitageee/kmaniac/internal/app"
	"github.com/armitageee/kmaniac/internal/config"
	"github.com/armitageee/kmaniac/internal/kafka"
)

var version = "dev"

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, "kmaniac:", err)
		os.Exit(1)
	}
}

func run(args []string) error {
	if len(args) == 0 {
		return app.Run("", "")
	}
	switch args[0] {
	case "probe":
		return probe(args[1:])
	case "config":
		if len(args) < 2 || args[1] != "check" {
			return errors.New("usage: kmaniac config check [--config path]")
		}
		return checkConfig(args[2:])
	case "tui":
		fs := flag.NewFlagSet("tui", flag.ContinueOnError)
		path := fs.String("config", "", "config path")
		contextName := fs.String("context", "", "context name")
		if err := fs.Parse(args[1:]); err != nil {
			return err
		}
		return app.Run(*path, *contextName)
	case "version", "--version", "-v":
		fmt.Println("kmaniac", version)
		return nil
	case "help", "--help", "-h":
		printUsage()
		return nil
	default:
		if strings.HasPrefix(args[0], "-") {
			fs := flag.NewFlagSet("kmaniac", flag.ContinueOnError)
			path := fs.String("config", "", "config path")
			contextName := fs.String("context", "", "context name")
			if err := fs.Parse(args); err != nil {
				return err
			}
			return app.Run(*path, *contextName)
		}
		return fmt.Errorf("unknown command %q", args[0])
	}
}

func probe(args []string) error {
	fs := flag.NewFlagSet("probe", flag.ContinueOnError)
	path := fs.String("config", "", "config path")
	contextName := fs.String("context", "", "context name")
	asJSON := fs.Bool("json", false, "print JSON")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *path == "" {
		*path = config.DefaultPath()
	}
	cfg, err := config.Load(*path)
	if err != nil {
		return err
	}
	ctx, err := cfg.Context(*contextName)
	if err != nil {
		return err
	}
	client, err := kafka.Dial(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = client.Close() }()
	result, err := client.Probe()
	if err != nil {
		return err
	}
	if *asJSON {
		return json.NewEncoder(os.Stdout).Encode(result)
	}
	fmt.Printf("OK: %d topics, %d brokers (%s)\n", result.Topics, len(result.Brokers), strings.Join(result.Brokers, ", "))
	return nil
}

func checkConfig(args []string) error {
	fs := flag.NewFlagSet("config check", flag.ContinueOnError)
	path := fs.String("config", "", "config path")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *path == "" {
		*path = config.DefaultPath()
	}
	cfg, err := config.Load(*path)
	if err != nil {
		return err
	}
	fmt.Printf("OK: %d contexts (%s)\n", len(cfg.Contexts), strings.Join(cfg.Names(), ", "))
	return nil
}

func printUsage() {
	fmt.Println(`kmaniac — keyboard-driven Kafka explorer

Usage:
  kmaniac [--config path] [--context name]
  kmaniac probe --config path [--context name] [--json]
  kmaniac config check [--config path]
  kmaniac version`)
}
