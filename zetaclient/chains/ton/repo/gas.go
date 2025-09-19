package repo

import (
	"context"
	"errors"

	"github.com/zeta-chain/node/zetaclient/chains/ton/rpc"
)

var (
	ErrFetchGasPrice      = errors.New("failed to fetch gas price (TON)")
	ErrParseGasPrice      = errors.New("failed to parse gas price (TON)")
	ErrGetMasterchainInfo = errors.New("failed to get masterchain info (TON)")
)

// GetGasPrice returns the most recent gas price and the latest block number.
func (repo *TONRepo) GetGasPrice(ctx context.Context) (uint64, uint64, error) {
	rawGasPrice, err := rpc.FetchGasConfigRPC(ctx, repo.tonClient)
	if err != nil {
		return 0, 0, errors.Join(ErrFetchGasPrice, err)
	}

	gasPrice, err := rpc.ParseGasPrice(rawGasPrice)
	if err != nil {
		return 0, 0, errors.Join(ErrParseGasPrice, err)
	}

	info, err := repo.tonClient.GetMasterchainInfo(ctx)
	if err != nil {
		return gasPrice, 0, errors.Join(ErrGetMasterchainInfo, err)
	}
	lastBlockNumber := uint64(info.Last.Seqno)

	return gasPrice, lastBlockNumber, nil
}
