package observer

import "context"

// ObserveGasPrice fetches on-chain gas config and reports it to Zetacore.
func (ob *Observer) ObserveGasPrice(ctx context.Context) error {
	// Gets the latest gas price and block number.
	gasPrice, blockNumber, err := ob.repo.GetGasPrice(ctx)
	if err != nil {
		return err
	}

	chain := ob.Chain()

	err = ob.repo.VoteGasPrice(ctx, chain, gasPrice, blockNumber)
	if err != nil {
		return err
	}

	ob.setLatestGasPrice(gasPrice) // TODO: should this only happen after?

	return nil
}
