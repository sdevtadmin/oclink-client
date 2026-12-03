// ocsim — имитатор агента OpenComputers для отладки хаба без Minecraft.
//
//	ocsim --hub http://127.0.0.1:7778 --token test --uid 123456789
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"

	"oclink/internal/ocsim"
)

func main() {
	hub := flag.String("hub", "http://127.0.0.1:7778", "адрес хаба (http)")
	token := flag.String("token", "test", "токен")
	uid := flag.String("uid", "123456789", "uid компьютера (9 цифр)")
	flag.Parse()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	fmt.Fprintf(os.Stderr, "ocsim: %s как %s/%s\n", *hub, *token, *uid)
	err := ocsim.Run(ctx, ocsim.Options{Hub: *hub, Token: *token, UID: *uid, Logf: func(f string, a ...any) {
		fmt.Fprintf(os.Stderr, "ocsim: "+f+"\n", a...)
	}})
	if err != nil && ctx.Err() == nil {
		fmt.Fprintln(os.Stderr, "ocsim:", err)
		os.Exit(1)
	}
}
