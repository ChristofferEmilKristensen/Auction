package main

import (
	"auction/auction/auctionpb"
	"context"
	"flag"
	"log"
	"net"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

type AuctionServer struct {
	auctionpb.UnimplementedAuctionServer

	mu            sync.Mutex
	highestBid    int32
	highestBidder string
	registered    map[string]bool
	end           time.Time // when auction ends

	role       string // "leader" or "backup"
	backupAddr string
	backupConn *grpc.ClientConn
	backupCli  auctionpb.AuctionClient
}

// NewAuctionServer creates a server with a 30-second auction.
func NewAuctionServer(duration time.Duration, role, backupAddr string) *AuctionServer {
	s := &AuctionServer{
		registered: make(map[string]bool),
		end:        time.Now().Add(duration),
		role:       role,
		backupAddr: backupAddr,
	}

	// If we are the leader and have a backup address, connect to backup
	if role == "leader" && backupAddr != "" {
		conn, err := grpc.Dial(backupAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			log.Printf("leader: failed to connect to backup at %s: %v", backupAddr, err)
		} else {
			s.backupConn = conn
			s.backupCli = auctionpb.NewAuctionClient(conn)
			log.Printf("leader: connected to backup at %s", backupAddr)
		}
	}
	return s
}

// Bid implements the Bid RPC.
func (s *AuctionServer) Bid(ctx context.Context, req *auctionpb.BidRequest) (*auctionpb.BidReply, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	now := time.Now()
	if now.After(s.end) {
		return &auctionpb.BidReply{
			Status: "fail",
			Info:   "auction is over",
		}, nil
	}

	amount := req.GetAmount()
	bidderID := req.GetBidderId()

	if bidderID == "" {
		return &auctionpb.BidReply{
			Status: "exception",
			Info:   "bidder_id must not be empty",
		}, nil
	}

	if amount <= s.highestBid {
		return &auctionpb.BidReply{
			Status:        "fail",
			Info:          "bid must be higher than current highest",
			HighestBid:    s.highestBid,
			HighestBidder: s.highestBidder,
		}, nil
	}

	// "First call to bid registers the bidder"
	if !s.registered[bidderID] {
		s.registered[bidderID] = true
	}

	// Prepare new state
	newHighestBid := amount
	newHighestBidder := bidderID

	// If this node is the leader, try to replicate state to backup
	if s.role == "leader" && s.backupCli != nil {
		repReq := &auctionpb.ReplicationRequest{
			HighestBid:    newHighestBid,
			HighestBidder: newHighestBidder,
			EndUnixNano:   s.end.UnixNano(),
		}
		for b := range s.registered {
			repReq.RegisteredBidders = append(repReq.RegisteredBidders, b)
		}

		// Very simple: short timeout, ignore error but log it
		repCtx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
		_, err := s.backupCli.Replicate(repCtx, repReq)
		cancel()
		if err != nil {
			log.Printf("leader: replication to backup failed: %v", err)
			// For simplicity, we STILL accept the bid locally.
			// If leader then crashes, last bid may be missing on backup.
		}
	}

	// Commit locally
	s.highestBid = newHighestBid
	s.highestBidder = newHighestBidder

	return &auctionpb.BidReply{
		Status:        "success",
		Info:          "bid accepted",
		HighestBid:    s.highestBid,
		HighestBidder: s.highestBidder,
	}, nil
}

// Result implements the Result RPC.
func (s *AuctionServer) Result(ctx context.Context, req *auctionpb.ResultRequest) (*auctionpb.ResultReply, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	now := time.Now()
	finished := now.After(s.end)

	info := "auction is still running"
	if finished {
		if s.highestBid == 0 {
			info = "auction finished with no bids"
		} else {
			info = "auction finished"
		}
	}

	return &auctionpb.ResultReply{
		Finished:      finished,
		HighestBid:    s.highestBid,
		HighestBidder: s.highestBidder,
		Info:          info,
	}, nil
}

// Replicate is called by the leader on the backup to copy state.
func (s *AuctionServer) Replicate(ctx context.Context, req *auctionpb.ReplicationRequest) (*auctionpb.ReplicationReply, error) {
	// Only meaningful on backup, but we keep it simple: leader won't call it on itself.
	s.mu.Lock()
	defer s.mu.Unlock()

	// Apply replicated state
	s.highestBid = req.GetHighestBid()
	s.highestBidder = req.GetHighestBidder()
	s.registered = make(map[string]bool)
	for _, b := range req.GetRegisteredBidders() {
		s.registered[b] = true
	}
	s.end = time.Unix(0, req.GetEndUnixNano())

	return &auctionpb.ReplicationReply{Ok: true}, nil
}

func main() {
	addr := flag.String("addr", ":50051", "gRPC listen address")
	role := flag.String("role", "leader", "leader or backup")
	backupAddr := flag.String("backup_addr", "", "backup address (for leader)")
	flag.Parse()

	auctionDuration := 30 * time.Second
	srv := NewAuctionServer(auctionDuration, *role, *backupAddr)

	lis, err := net.Listen("tcp", *addr)
	if err != nil {
		log.Fatalf("failed to listen on %s: %v", *addr, err)
	}

	grpcServer := grpc.NewServer()
	auctionpb.RegisterAuctionServer(grpcServer, srv)

	log.Printf("Auction %s node listening on %s", *role, *addr)
	log.Printf("Auction will end in %v at %s", auctionDuration, srv.end.Format(time.RFC3339))

	// After 30 seconds, stop the server.
	go func() {
		time.Sleep(auctionDuration)
		log.Println("Auction time is over, shutting down gRPC server...")
		grpcServer.GracefulStop()
	}()

	if err := grpcServer.Serve(lis); err != nil {
		log.Fatalf("failed to serve: %v", err)
	}
}
