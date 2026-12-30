package main

import (
	"bufio"
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
)

func main() {
	server := flag.String("server", "http://127.0.0.1:9400", "fstore-lake HTTP server URL")
	token := flag.String("token", os.Getenv("API_AUTH_TOKEN"), "optional Bearer auth token")
	execSQL := flag.String("e", "", "execute a single SQL statement and exit")
	flag.Parse()

	if *execSQL != "" {
		if err := runQuery(*server, *token, *execSQL); err != nil {
			fmt.Fprintf(os.Stderr, "ERROR: %v\n", err)
			os.Exit(1)
		}
		return
	}

	fmt.Printf("flsql (FStore-Lake Hive/ANSI SQL CLI) connected to %s\nType SQL ending with ';', or 'exit' to quit.\n", *server)
	scanner := bufio.NewScanner(os.Stdin)
	var buf strings.Builder
	for {
		if buf.Len() == 0 {
			fmt.Print("flsql> ")
		} else {
			fmt.Print("    -> ")
		}
		if !scanner.Scan() {
			break
		}
		line := strings.TrimSpace(scanner.Text())
		if buf.Len() == 0 && (strings.EqualFold(line, "exit") || strings.EqualFold(line, "quit") || line == `\q`) {
			break
		}
		if line == "" {
			continue
		}
		if buf.Len() > 0 {
			buf.WriteByte(' ')
		}
		buf.WriteString(line)
		if strings.HasSuffix(line, ";") {
			q := strings.TrimSuffix(strings.TrimSpace(buf.String()), ";")
			buf.Reset()
			if err := runQuery(*server, *token, q); err != nil {
				fmt.Fprintf(os.Stderr, "ERROR: %v\n", err)
			}
		}
	}
}

func runQuery(server, token, q string) error {
	body, _ := json.Marshal(map[string]string{"query": q})
	req, err := http.NewRequest(http.MethodPost, strings.TrimRight(server, "/")+"/v1/sql", bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	if resp.StatusCode >= 300 {
		return fmt.Errorf("HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(raw)))
	}
	var out struct {
		Columns []struct {
			Name string `json:"name"`
		} `json:"columns"`
		Rows     [][]any `json:"rows"`
		Message  string  `json:"message"`
		RowCount int     `json:"row_count"`
	}
	if err := json.Unmarshal(raw, &out); err != nil {
		return err
	}
	if len(out.Columns) == 0 {
		fmt.Println(out.Message)
		return nil
	}
	widths := make([]int, len(out.Columns))
	for i, c := range out.Columns {
		widths[i] = len(c.Name)
	}
	strRows := make([][]string, len(out.Rows))
	for r, row := range out.Rows {
		sr := make([]string, len(out.Columns))
		for c := range out.Columns {
			s := "NULL"
			if c < len(row) && row[c] != nil {
				s = fmt.Sprint(row[c])
			}
			sr[c] = s
			if len(s) > widths[c] {
				widths[c] = len(s)
			}
		}
		strRows[r] = sr
	}
	sep := "+"
	for _, w := range widths {
		sep += strings.Repeat("-", w+2) + "+"
	}
	fmt.Println(sep)
	fmt.Print("|")
	for i, c := range out.Columns {
		fmt.Printf(" %-*s |", widths[i], c.Name)
	}
	fmt.Println()
	fmt.Println(sep)
	for _, sr := range strRows {
		fmt.Print("|")
		for i, s := range sr {
			fmt.Printf(" %-*s |", widths[i], s)
		}
		fmt.Println()
	}
	fmt.Println(sep)
	fmt.Printf("(%d rows)\n", out.RowCount)
	return nil
}
