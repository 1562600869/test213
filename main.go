package main

import (
	"flag"
	"fmt"
	"os"
	"strings"
	"udp-file-transfer/transfer"
)

const defaultWindowSize = 16

func main() {
	sendCmd := flag.NewFlagSet("send", flag.ExitOnError)
	sendFile := sendCmd.String("file", "", "File to send")
	sendTo := sendCmd.String("to", "", "Destination address (host:port)")
	sendFiles := sendCmd.String("files", "", "Comma-separated list of files to send")

	recvCmd := flag.NewFlagSet("recv", flag.ExitOnError)
	recvPort := recvCmd.Int("port", 9000, "Port to listen on")
	recvOut := recvCmd.String("out", "./", "Output directory")

	if len(os.Args) < 2 {
		fmt.Println("Expected 'send' or 'recv' subcommand")
		os.Exit(1)
	}

	switch os.Args[1] {
	case "send":
		sendCmd.Parse(os.Args[2:])

		var files = make([]string, 0)
		if *sendFile != "" {
			files = append(files, *sendFile)
		}
		if *sendFiles != "" {
			files = append(files, strings.Split(*sendFiles, ",")...)
		}

		if len(files) == 0 {
			fmt.Println("Please specify --file or --files")
			os.Exit(1)
		}

		if *sendTo == "" {
			fmt.Println("Please specify --to address")
			os.Exit(1)
		}

		sender, err := transfer.NewSender(*sendTo, defaultWindowSize)
		if err != nil {
			fmt.Printf("Failed to create sender: %v\n", err)
			os.Exit(1)
		}
		defer sender.Close()

		fmt.Printf("Sending files: %v\n", files)
		err = sender.SendFiles(files)
		if err != nil {
			fmt.Printf("Failed to send files: %v\n", err)
			os.Exit(1)
		}

		stats := sender.Stats()
		fmt.Println("\nTransfer completed!")
		fmt.Printf("Total bytes: %d\n", stats.TotalBytes())
		fmt.Printf("Total packets: %d\n", stats.TotalPackets())
		fmt.Printf("Retransmitted: %d\n", stats.Retransmitted())
		fmt.Printf("Retransmission rate: %.2f%%\n", stats.RetransmissionRate()*100)
		fmt.Printf("Average RTT: %v\n", stats.AverageRTT())
		fmt.Printf("Throughput: %.2f MB/s\n", stats.Throughput()/1024/1024)
		fmt.Printf("Duration: %v\n", stats.Duration())

	case "recv":
		recvCmd.Parse(os.Args[2:])

		receiver, err := transfer.NewReceiver(*recvPort, *recvOut, defaultWindowSize)
		if err != nil {
			fmt.Printf("Failed to create receiver: %v\n", err)
			os.Exit(1)
		}
		defer receiver.Close()

		fmt.Printf("Listening on port %d, output to %s\n", *recvPort, *recvOut)
		err = receiver.Receive()
		if err != nil {
			fmt.Printf("Failed to receive: %v\n", err)
			os.Exit(1)
		}

	default:
		fmt.Println("Expected 'send' or 'recv' subcommand")
		os.Exit(1)
	}
}
