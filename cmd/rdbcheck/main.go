package main

import (
	"fmt"
	"io"
	"os"
	"time"

	"github.com/lbp0200/BoltDB/internal/backup"
)

const usageText = `Usage: rdb_snapshot.sh <command> [args]

Commands:
  list [backup_dir]                 List managed RDB snapshots (newest first)
  latest [backup_dir]               Print the newest managed RDB snapshot path
  validate <path|latest> [backup_dir]
                                    Validate an RDB snapshot by loading it into a
                                    temporary Badger store (read-only)
  help                              Show this help

Default backup_dir: $BOLTDB_BACKUP_DIR, or ./backup when unset.
`

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

func run(args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		_, _ = fmt.Fprint(stderr, usageText)
		return 2
	}
	command := args[0]
	if command == "help" || command == "-h" || command == "--help" {
		_, _ = fmt.Fprint(stdout, usageText)
		return 0
	}
	switch command {
	case "list":
		dir, ok := backupDirArg(args[1:], stderr)
		if !ok {
			return 2
		}
		snapshots, err := backup.ListManagedRDBSnapshots(dir)
		if err != nil {
			_, _ = fmt.Fprintf(stderr, "rdbcheck: list %s: %v\n", dir, err)
			return 1
		}
		for _, snapshot := range snapshots {
			_, _ = fmt.Fprintf(
				stdout,
				"%s\t%d\t%s\n",
				snapshot.ModTime.UTC().Format(time.RFC3339Nano),
				snapshot.Size,
				snapshot.Path,
			)
		}
		return 0
	case "latest":
		dir, ok := backupDirArg(args[1:], stderr)
		if !ok {
			return 2
		}
		path, err := backup.LatestRDBSnapshot(dir)
		if err != nil {
			_, _ = fmt.Fprintf(stderr, "rdbcheck: latest %s: %v\n", dir, err)
			return 1
		}
		_, _ = fmt.Fprintln(stdout, path)
		return 0
	case "validate":
		return runValidate(args[1:], stdout, stderr)
	default:
		_, _ = fmt.Fprintf(stderr, "rdbcheck: unknown command %q\n%s", command, usageText)
		return 2
	}
}

func backupDirArg(args []string, stderr io.Writer) (string, bool) {
	if len(args) > 1 {
		_, _ = fmt.Fprintln(stderr, "rdbcheck: too many arguments")
		return "", false
	}
	if len(args) == 1 {
		return args[0], true
	}
	if dir := os.Getenv("BOLTDB_BACKUP_DIR"); dir != "" {
		return dir, true
	}
	return "./backup", true
}

func runValidate(args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 || len(args) > 2 {
		_, _ = fmt.Fprintln(stderr, "rdbcheck: validate expects <path|latest> [backup_dir]")
		return 2
	}
	path := args[0]
	if path == "latest" {
		dir := "./backup"
		if len(args) == 2 {
			dir = args[1]
		} else if envDir := os.Getenv("BOLTDB_BACKUP_DIR"); envDir != "" {
			dir = envDir
		}
		var err error
		path, err = backup.LatestRDBSnapshot(dir)
		if err != nil {
			_, _ = fmt.Fprintf(stderr, "rdbcheck: latest %s: %v\n", dir, err)
			return 1
		}
	} else if len(args) == 2 {
		_, _ = fmt.Fprintln(stderr, "rdbcheck: backup_dir is only valid with latest")
		return 2
	}
	if err := backup.ValidateRDBSnapshot(path); err != nil {
		_, _ = fmt.Fprintf(stderr, "rdbcheck: validate %s: %v\n", path, err)
		return 1
	}
	_, _ = fmt.Fprintf(stdout, "OK\t%s\n", path)
	return 0
}
