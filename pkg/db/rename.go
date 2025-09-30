package db

import (
	"bufio"
	"context"
	"fmt"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/daangn/dynamoutil/pkg/config"
	aurora "github.com/logrusorgru/aurora"
	"github.com/rs/zerolog/log"
)

// RenameMetrics holds metrics for each rename operation.
type renameMetrics struct {
	Count    int32
	Duration time.Duration
}

// Rename reads before-after pairs from the YAML file and renames attributes in a DynamoDB table.
func Rename(cfg *config.DynamoDBRenameConfig) error {
	ctx := context.TODO()

	fmt.Println(
		aurora.Bold(aurora.Green("Target")),
		aurora.BrightBlue("region: ").String()+cfg.Target.Region+" ",
		aurora.BrightBlue("table: ").String()+cfg.Target.TableName+" ",
		aurora.BrightBlue("endpoint: ").String()+cfg.Target.Endpoint,
	)

	fmt.Printf("\nAre you sure about renaming attributes in %s? [Y/n] ", aurora.BrightBlue(cfg.Target.TableName))
	yn, _ := bufio.NewReader(os.Stdin).ReadString('\n')
	if strings.Trim(yn, "\n") != "Y" {
		fmt.Println(aurora.Green("Goodbye👋"))
		return nil
	}
	fmt.Print("\n")

	targetDB, err := new(cfg.Target)
	if err != nil {
		log.Fatal().Err(err).Msg("Failed to connect to target database. Check .dynamoutil.yaml or target database status")
	}

	oo, err := targetDB.DescribeTable(ctx, &dynamodb.DescribeTableInput{
		TableName: &cfg.Target.TableName,
	})
	if err != nil {
		log.Fatal().Err(err).Msg("Target table does not exist")
	}

	// Extract the primary key attributes from the KeySchema
	var partitionKey, sortKey string
	for _, keyElement := range oo.Table.KeySchema {
		if keyElement.KeyType == types.KeyTypeHash {
			partitionKey = *keyElement.AttributeName
		} else if keyElement.KeyType == types.KeyTypeRange {
			sortKey = *keyElement.AttributeName
		}
	}
	fmt.Printf("Partition Key: %s, Sort Key: %s\n", partitionKey, sortKey)

	fmt.Println()
	var lastKey map[string]types.AttributeValue

	// Metrics for each rename operation
	metrics := make(map[string]*renameMetrics)
	for _, rename := range cfg.Rename {
		metrics[fmt.Sprintf("%s -> %s", rename.Before, rename.After)] = &renameMetrics{}
	}

	wg := sync.WaitGroup{}
	now := time.Now()
	var ops int32
	var readOps int32

	// Display progress
	go func() {
		for {
			time.Sleep(time.Millisecond * 100)
			fmt.Printf("\r\tTime spent: %.1f. Read %d items, Processed %d items. %.2f items/s", time.Since(now).Seconds(), aurora.Blue(readOps), aurora.Blue(ops), aurora.Blue(float64(ops)/(time.Since(now).Seconds())))
		}
	}()

	// Scan and process items
	for {
		o, err := targetDB.Scan(ctx, &dynamodb.ScanInput{
			TableName:         &cfg.Target.TableName,
			Limit:             aws.Int32(2500),
			ExclusiveStartKey: lastKey,
		})
		if err != nil {
			log.Fatal().Err(err).Msg("Failed to scan target dynamodb")
		}
		atomic.AddInt32(&readOps, int32(len(o.Items)))

		var (
			deleteChunks [][]types.WriteRequest
			putChunks    [][]types.WriteRequest
			deleteWrs    []types.WriteRequest
			putWrs       []types.WriteRequest
		)

		for _, item := range o.Items {
			// Track time spent on each rename operation
			itemStart := time.Now()
			renamed := false
			// Rename attributes based on the configuration
			for _, rename := range cfg.Rename {
				if val, exists := item[rename.Before]; exists {
					item[rename.After] = val
					delete(item, rename.Before)
					metricsKey := fmt.Sprintf("%s -> %s", rename.Before, rename.After)
					atomic.AddInt32(&metrics[metricsKey].Count, 1)
					metrics[metricsKey].Duration += time.Since(itemStart)
					renamed = true
				}
			}

			if !renamed {
				continue
			}

			atomic.AddInt32(&ops, 1)

			key := map[string]types.AttributeValue{
				partitionKey: item[partitionKey],
				sortKey:      item[sortKey],
			}

			// Prepare DeleteRequest and PutRequest
			deleteRequest := &types.DeleteRequest{Key: key}
			putRequest := &types.PutRequest{Item: item}

			// Add the Delete request to deleteWrs
			deleteWrs = append(deleteWrs, types.WriteRequest{
				DeleteRequest: deleteRequest,
			})

			// Add the Put request to putWrs
			putWrs = append(putWrs, types.WriteRequest{
				PutRequest: putRequest,
			})

			// Batch in chunks of 25 requests as DynamoDB limits
			if len(deleteWrs) >= 25 {
				deleteChunks = append(deleteChunks, deleteWrs)
				deleteWrs = []types.WriteRequest{}
			}
			if len(putWrs) >= 25 {
				putChunks = append(putChunks, putWrs)
				putWrs = []types.WriteRequest{}
			}

			// Record time taken for renaming this item
			for _, rename := range cfg.Rename {
				metricsKey := fmt.Sprintf("%s -> %s", rename.Before, rename.After)
				metrics[metricsKey].Duration += time.Since(itemStart)
			}
		}

		// Add remaining requests to chunks
		if len(deleteWrs) > 0 {
			deleteChunks = append(deleteChunks, deleteWrs)
		}
		if len(putWrs) > 0 {
			putChunks = append(putChunks, putWrs)
		}

		// Process delete requests
		for _, chunk := range deleteChunks {
			wg.Add(1)
			go func(chunk []types.WriteRequest) {
				defer wg.Done()
				batchWrite(ctx, targetDB, map[string][]types.WriteRequest{
					cfg.Target.TableName: chunk,
				})
			}(chunk)
		}

		// Wait for all delete requests to complete before proceeding with put requests
		wg.Wait()

		// Process put requests
		for _, chunk := range putChunks {
			wg.Add(1)
			go func(chunk []types.WriteRequest) {
				defer wg.Done()
				batchWrite(ctx, targetDB, map[string][]types.WriteRequest{
					cfg.Target.TableName: chunk,
				})
			}(chunk)
		}
		wg.Wait()

		if o.LastEvaluatedKey != nil {
			lastKey = o.LastEvaluatedKey
			continue
		}

		break
	}
	wg.Wait()
	since := time.Since(now)
	time.Sleep(time.Millisecond * 110)

	fmt.Print("\n\n")
	fmt.Printf("Renamed %d items of %s table.\nExecution Time: %.2f seconds\nAvg: %.2f ops/s\n",
		aurora.Green(ops),
		aurora.BrightBlue(cfg.Target.TableName),
		aurora.Green(since.Seconds()),
		aurora.Green(float64(ops)/since.Seconds()),
	)

	// Print metrics for each rename operation
	fmt.Println("\nDetailed Rename Metrics:")
	for key, metric := range metrics {
		if metric.Count == 0 {
			fmt.Printf("%s: No items changed\n", aurora.BrightBlue(key))
			continue
		}

		avgTime := metric.Duration.Seconds() / float64(metric.Count)
		fmt.Printf("%s: %d items changed, Total Time: %.2f seconds, Avg Time per item: %.4f seconds\n",
			aurora.BrightBlue(key),
			aurora.Green(metric.Count),
			aurora.Green(metric.Duration.Seconds()),
			aurora.Green(avgTime),
		)
	}

	return nil
}
