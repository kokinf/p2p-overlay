package main

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"strings"
	"time"

	"p2p-overlay/internal/node"
	"p2p-overlay/internal/nodeid"
)

func runConsole(ctx context.Context, n *node.Node, in io.Reader, out io.Writer) {
	fmt.Fprintln(out, "state | lookup NODEID | alias NAME | send NODEID|@NAME TEXT | file NODEID|@NAME PATH | quit")
	scanner := bufio.NewScanner(in)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "quit" {
			return
		}
		if line == "" {
			continue
		}
		op, cancel := context.WithTimeout(ctx, 2*time.Minute)
		err := consoleCommand(op, n, out, line)
		cancel()
		if err != nil {
			fmt.Fprintln(out, "error:", err)
		}
	}
	if err := scanner.Err(); err != nil {
		fmt.Fprintln(out, "error:", err)
	}
}

func consoleCommand(ctx context.Context, n *node.Node, out io.Writer, line string) error {
	cmd, args, _ := strings.Cut(line, " ")
	if cmd == "state" {
		return json.NewEncoder(out).Encode(map[string]any{"node_id": n.ID.String(), "contacts": len(n.RT.Closest(n.ID, 0)), "records": n.Store.Size(), "tunnels": len(n.Tunnels.ListSender())})
	}
	if cmd == "alias" {
		return n.PublishAlias(ctx, args)
	}
	if cmd != "lookup" && cmd != "send" && cmd != "file" {
		return fmt.Errorf("unknown command %q", cmd)
	}
	target, body, _ := strings.Cut(strings.TrimSpace(args), " ")
	var id nodeid.ID
	var err error
	if alias, ok := strings.CutPrefix(target, "@"); ok && cmd != "lookup" {
		rec, resolveErr := n.ResolveAlias(ctx, alias)
		if resolveErr != nil {
			return resolveErr
		}
		id = rec.NodeID
	} else {
		id, err = nodeid.ParseHex(target)
	}
	if err != nil {
		return err
	}
	if cmd == "lookup" {
		r, err := n.Lookup(ctx, id)
		if err != nil {
			return err
		}
		return json.NewEncoder(out).Encode(r)
	}
	if body == "" {
		return fmt.Errorf("%s requires a payload", cmd)
	}
	if cmd == "file" {
		err = n.SendFile(ctx, id, body)
	} else {
		err = n.SendMessage(ctx, id, body)
	}
	if err == nil {
		fmt.Fprintln(out, "delivered")
	}
	return err
}
