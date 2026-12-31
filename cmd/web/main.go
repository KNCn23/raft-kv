//go:build js && wasm

// Command web is the WebAssembly module of the demo page. It puts one object
// named raftDemo into the page.
package main

import (
	"encoding/json"
	"syscall/js"

	"github.com/KNCn23/raft-kv/internal/demo"
)

func main() {
	var w *demo.World
	encode := func(v any) any {
		b, err := json.Marshal(v)
		if err != nil {
			panic(err)
		}
		return string(b)
	}
	functions := map[string]any{}
	add := func(name string, f func(args []js.Value) any) {
		functions[name] = js.FuncOf(func(_ js.Value, args []js.Value) any { return f(args) })
	}
	add("reset", func(a []js.Value) any { w = demo.New(a[0].Int(), uint64(a[1].Int())); return nil })
	add("advance", func(a []js.Value) any { w.Advance(a[0].Float()); return nil })
	add("frame", func([]js.Value) any { return encode(w.Frame()) })
	add("state", func([]js.Value) any { return encode(w.State()) })
	add("leader", func([]js.Value) any { return w.Leader() })
	add("crash", func(a []js.Value) any { w.Crash(a[0].Int()); return nil })
	add("restart", func(a []js.Value) any { w.Restart(a[0].Int()); return nil })
	add("setAway", func(a []js.Value) any { w.SetAway(a[0].Int(), a[1].Bool()); return nil })
	add("ask", func(a []js.Value) any { return w.Ask(a[0].String(), a[1].String(), a[2].String()) })
	js.Global().Set("raftDemo", functions)
	select {}
}
