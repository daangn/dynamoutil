package db

import (
	"context"
	"fmt"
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

// Copy copy dynamodb items from origin to target table.
// This performs BatchGetItems from origin dynamodb table, and
// BatchPutItems to target dynamodb table.
func Copy(cfg *config.DynamoDBCopyConfig) error {
	ctx := context.TODO()

	originDB, err := new(cfg.Origin)
	if err != nil {
		log.Fatal().Err(err).Msg("Failed to connect to origin database. Check .dynamoutil.yaml or origin database status")
	}
	targetDB, err := new(cfg.Target)
	if err != nil {
		log.Fatal().Err(err).Msg("Failed to connect to target database. Check .dynamoutil.yaml or target database status")
	}

	oo, err := originDB.DescribeTable(ctx, &dynamodb.DescribeTableInput{
		TableName: &cfg.Origin.TableName,
	})
	if err != nil {
		log.Fatal().Err(err).Msg("Origin table does not exist")
	}

	_, err = targetDB.DescribeTable(ctx, &dynamodb.DescribeTableInput{
		TableName: &cfg.Target.TableName,
	})
	if err != nil {
		if strings.Contains(err.Error(), "ResourceNotFoundException") {
			// Target table doesn't exist, create it if billing config is provided
			if cfg.BillingConfig == nil {
				return fmt.Errorf("target table does not exist and no billing configuration provided")
			}

			cti := &dynamodb.CreateTableInput{
				KeySchema:            oo.Table.KeySchema,
				AttributeDefinitions: oo.Table.AttributeDefinitions,
				TableName:            &cfg.Target.TableName,
			}

			// Set billing mode from configuration
			if cfg.BillingConfig.BillingMode == "ON_DEMAND" {
				cti.BillingMode = types.BillingModePayPerRequest
			} else {
				cti.BillingMode = types.BillingModeProvisioned
				if cfg.BillingConfig.ReadCapacityUnits != nil && cfg.BillingConfig.WriteCapacityUnits != nil {
					cti.ProvisionedThroughput = &types.ProvisionedThroughput{
						ReadCapacityUnits:  cfg.BillingConfig.ReadCapacityUnits,
						WriteCapacityUnits: cfg.BillingConfig.WriteCapacityUnits,
					}
				} else {
					return fmt.Errorf("provisioned mode requires read and write capacity units")
				}
			}

			if len(oo.Table.GlobalSecondaryIndexes) > 0 {
				var gsi []types.GlobalSecondaryIndex
				for _, idx := range oo.Table.GlobalSecondaryIndexes {
					newIdx := types.GlobalSecondaryIndex{
						IndexName:  idx.IndexName,
						KeySchema:  idx.KeySchema,
						Projection: idx.Projection,
					}
					// Only set provisioned throughput for GSI if using PROVISIONED billing mode
					if cti.BillingMode == types.BillingModeProvisioned {
						newIdx.ProvisionedThroughput = cti.ProvisionedThroughput
					}
					gsi = append(gsi, newIdx)
				}
				cti.GlobalSecondaryIndexes = gsi
			}

			if len(oo.Table.LocalSecondaryIndexes) > 0 {
				var lsi []types.LocalSecondaryIndex
				for _, idx := range oo.Table.LocalSecondaryIndexes {
					lsi = append(lsi, types.LocalSecondaryIndex{
						IndexName:  idx.IndexName,
						KeySchema:  idx.KeySchema,
						Projection: idx.Projection,
					})
				}
				cti.LocalSecondaryIndexes = lsi
			}

			fmt.Printf("Creating target table %s...\n", aurora.BrightBlue(cfg.Target.TableName))
			_, err := targetDB.CreateTable(ctx, cti)
			if err != nil {
				return fmt.Errorf("failed to create target table: %w", err)
			}
			fmt.Println(aurora.Green("✓ Target table created successfully"))
		} else {
			return fmt.Errorf("failed to describe target table: %w", err)
		}
	}

	fmt.Println()
	var lastKey map[string]types.AttributeValue

	wg := sync.WaitGroup{}
	now := time.Now()
	var ops int32
	var readOps int32
	go func() {
		for {
			time.Sleep(time.Millisecond * 100)
			fmt.Printf("\r\tTime spent: %.1f. Read %d items, Writes %d items. %.2f items/s", time.Since(now).Seconds(), aurora.Blue(readOps), aurora.Blue(ops), aurora.Blue(float64(ops)/(time.Since(now).Seconds())))
		}
	}()

	for {
		o, err := originDB.Scan(ctx, &dynamodb.ScanInput{
			TableName:         &cfg.Origin.TableName,
			Limit:             aws.Int32(2500),
			ExclusiveStartKey: lastKey,
		})
		if err != nil {
			log.Fatal().Err(err).Msg("Failed to scan origin dynamodb")
		}
		atomic.AddInt32(&readOps, int32(len(o.Items)))

		var (
			chunks [][]types.WriteRequest
			wrs    []types.WriteRequest
		)
		cnt := len(o.Items)
		for i, item := range o.Items {
			wrs = append(wrs, types.WriteRequest{
				PutRequest: &types.PutRequest{
					Item: item,
				},
			})
			if (i+1)%25 == 0 || i == cnt-1 {
				chunks = append(chunks, wrs)
				wrs = []types.WriteRequest{}
			}
		}

		wg.Add(1)
		go func() {
			defer wg.Done()

			for _, ch := range chunks {
				batchWrite(ctx, targetDB, map[string][]types.WriteRequest{
					cfg.Target.TableName: ch,
				})
				atomic.AddInt32(&ops, int32(len(ch)))
			}

		}()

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
	fmt.Printf("Copied %d items of %s table.\nExecution Time: %.2f seconds\nAvg: %.2f ops/s\n",
		aurora.Green(ops),
		aurora.BrightBlue(cfg.Origin.TableName),
		aurora.Green(since.Seconds()),
		aurora.Green(float64(ops)/since.Seconds()),
	)
	return nil
}
