package main

import (
	"auction/auction/auctionpb"
	"bufio"
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"strconv"
	"strings"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func main() {
	addr := flag.String("addr", "localhost:50051", "gRPC server address")
	bidderID := flag.String("bidder", "user1", "bidder ID")
	flag.Parse()

	conn, err := grpc.Dial(*addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		log.Fatalf("failed to dial server: %v", err)
	}
	defer conn.Close()

	client := auctionpb.NewAuctionClient(conn)

	fmt.Printf("Connected to auction server at %s\n", *addr)
	fmt.Println("Commands:")
	fmt.Println("  bid <amount>  - place a bid")
	fmt.Println("  result        - show current result")
	fmt.Println("  quit          - exit client")

	reader := bufio.NewScanner(os.Stdin)

	for {
		fmt.Print("> ")
		if !reader.Scan() {
			break
		}
		line := strings.TrimSpace(reader.Text())
		if line == "" {
			continue
		}

		parts := strings.Fields(line)
		cmd := strings.ToLower(parts[0])

		switch cmd {
		case "quit", "exit":
			fmt.Println("Exiting client.")
			return

		case "bid":
			if len(parts) != 2 {
				fmt.Println("Usage: bid <amount>")
				continue
			}
			amt, err := strconv.Atoi(parts[1])
			if err != nil {
				fmt.Println("amount must be an integer")
				continue
			}

			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			resp, err := client.Bid(ctx, &auctionpb.BidRequest{
				Amount:   int32(amt),
				BidderId: *bidderID,
			})
			cancel()
			if err != nil {
				fmt.Printf("Bid error: %v\n", err)
				continue
			}
			fmt.Printf("Bid status: %s (%s), highest=%d by %s\n",
				resp.GetStatus(), resp.GetInfo(), resp.GetHighestBid(), resp.GetHighestBidder())

		case "result":
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			resp, err := client.Result(ctx, &auctionpb.ResultRequest{})
			cancel()
			if err != nil {
				fmt.Printf("Result error: %v\n", err)
				continue
			}
			state := "ONGOING"
			if resp.GetFinished() {
				state = "FINISHED"
			}
			fmt.Printf("State: %s | highest=%d by %s | info=%s\n",
				state, resp.GetHighestBid(), resp.GetHighestBidder(), resp.GetInfo())

		default:
			fmt.Println("Unknown command. Use: bid, result, quit")
		}
	}
}
