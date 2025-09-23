package observer

import (
	"context"
	"encoding/hex"
	"fmt"

	"cosmossdk.io/math"
	eth "github.com/ethereum/go-ethereum/common"
	"github.com/pkg/errors"
	"github.com/tonkeeper/tongo/ton"

	"github.com/zeta-chain/node/pkg/coin"
	toncontracts "github.com/zeta-chain/node/pkg/contracts/ton"
	"github.com/zeta-chain/node/x/crosschain/types"
	"github.com/zeta-chain/node/zetaclient/chains/ton/rpc"
	"github.com/zeta-chain/node/zetaclient/compliance"
	zetaclientconfig "github.com/zeta-chain/node/zetaclient/config"
	"github.com/zeta-chain/node/zetaclient/logs"
	"github.com/zeta-chain/node/zetaclient/zetacore"
)

// ------------------------------------------------------------------------------------------------
// ObserveTransactions
// ------------------------------------------------------------------------------------------------

const paginationLimit = 100

// ObserveTransactions monitors the Gateway's account for new transactions (inbound and outbound).
//
// Because of TON's architecture, this function has to scan for all net-new transactions.
// So, although its main main purpose is to observe inbounds, it might also observe outbounds.
// (If a signer broadcasts a transaction, it will be observed here).
func (ob *Observer) ObserveTransactions(ctx context.Context) error {
	logger := ob.Logger().Inbound

	// Get the last scanned transaction.
	lastScannedTx := ob.LastTxScanned()
	if lastScannedTx == "" {
		lastTransaction, err := ob.repo.GetLastTransaction(ctx)
		if err != nil {
			return err
		}
		lastScannedTx = lastTransaction
		ob.WithLastTxScanned(lastScannedTx)
	}

	// Get new transactions since the last scanned transaction.
	txs, err := ob.repo.GetTransactionsSince(ctx, lastScannedTx)
	if err != nil {
		return err
	}

	if len(txs) == 0 {
		return nil // no-op
	}

	logger.Info().Int("transactions", len(txs)).Msg("observed some transactions")

	if numberOfTransactions := len(txs); numberOfTransactions > paginationLimit {
		logger.Info().
			Int("transactions", numberOfTransactions).
			Int("limit", paginationLimit).
			Msg("number of observed transactions exceeds pagination limit; processing only some")
		txs = txs[:paginationLimit]
	}

	for _, rawTx := range txs {
		// Parse the transaction.
		tx, skip, err := ob.parseTransaction(rawTx)
		if err != nil {
			if skip {
				logger.Warn().
					Err(err).
					Any("raw_tx", rawTx).
					Msg("skipping transaction; failed to parse it")
				continue
			} else {
				return err
			}
		}

		txLogger := logger.With().Fields(txLogFields(tx)).Logger()

		// Skip the transaction if it is a failed transaction.
		if tx.ExitCode != 0 {
			txLogger.Warn().Msg("skipping failed transaction")
			ob.saveLastScannedTx(tx)
			continue
		}

		switch {
		// Process outbound transaction.
		case tx.IsOutbound():
			err := ob.addOutboundTracker(ctx, tx)
			if err != nil {
				txLogger.Error().Err(err).Msg("unable to add outbound tracker")
				return errors.Wrap(err, "unable to add outbound tracker")
			}
		// Process inbound transaction.
		case tx.IsInbound():
			err := ob.voteInbound(ctx, tx)
			if err != nil {
				txLogger.Error().Err(err).Msg("failed to vote for inbound transaction")
				txHash := tx.Hash().Hex()
				return errors.Wrapf(err, "failed to vote for inbound transaction: %s", txHash)
			}
		default:
			panic("unreachable code")
		}

		// Updates the cursor to the last scanned transaction.
		ob.saveLastScannedTx(tx)
	}

	return nil
}

// addOutboundTracker posts an outbound tracker to Zetacore.
//
// In most cases this function does nothing, since signers usually post trackers first.
func (ob *Observer) addOutboundTracker(ctx context.Context, tx *toncontracts.Transaction) error {
	auth, err := tx.OutboundAuth()
	if err != nil {
		return err
	}

	outboundSignerAddress := auth.Signer
	tssSignerAddress := ob.repo.TSSSignerAddress()

	if outboundSignerAddress != tssSignerAddress {
		ob.Logger().Inbound.Warn().
			Fields(txLogFields(tx)).
			Stringer("tss_signer", tssSignerAddress).
			Stringer("outbound_signer", outboundSignerAddress).
			Msg("signer is not TSS; not adding outbound tracker")
		return nil
	}

	chainID := ob.Chain().ChainId
	nonce := uint64(auth.Seqno)
	return ob.repo.PostOutboundTracker(ctx, chainID, nonce, tx.Transaction)
}

// ------------------------------------------------------------------------------------------------
// ProcessInboundTrackers
// ------------------------------------------------------------------------------------------------

// ProcessInboundTrackers processes the available inbound trackers (missed transactions).
func (ob *Observer) ProcessInboundTrackers(ctx context.Context) error {
	trackers, err := ob.repo.GetInboundTrackers(ctx)
	if err != nil {
		return err
	}

	for _, tracker := range trackers {
		ob.processInboundTracker(ctx, tracker)
	}

	return nil
}

// processInboundTracker processes a single inbound tracker.
//
// If any errors occur while processing the tracker, this function logs the error and returns
// prematurely, effectively skipping the (problematic) inbound tracker.
func (ob *Observer) processInboundTracker(ctx context.Context, tracker types.InboundTracker) {
	txHash := tracker.TxHash

	logger := ob.Logger().Inbound.With().Str(logs.FieldTx, txHash).Logger()
	logSkipped := func(err error, reason string) {
		logger.Warn().Err(err).Str("reason", reason).Msg("skipping inbound tracker")
	}

	lt, hash, err := rpc.TransactionHashFromString(txHash)
	if err != nil {
		logSkipped(err, "unable to parse hash")
		return
	}

	gatewayAccountID := ob.repo.Gateway.AccountID()
	rawTx, err := ob.repo.TONClient.GetTransaction(ctx, gatewayAccountID, lt, hash)
	if err != nil {
		logSkipped(err, "unable to get transaction")
		return
	}

	tx, unrelated, err := ob.parseTransaction(rawTx)
	if err != nil {
		if unrelated {
			logSkipped(err, "unrelated transaction")
		} else {
			logSkipped(err, "unexpected error")
		}
		return
	}

	if tx.ExitCode != 0 {
		logSkipped(nil, "failed transaction")
		return
	}

	if tx.IsOutbound() {
		logSkipped(nil, "outbound transaction")
		return
	}

	err = ob.voteInbound(ctx, tx)
	if err != nil {
		logSkipped(err, "vote failed")
		return
	}

	logger.Info().Msg("processed inbound tracker")
}

// ------------------------------------------------------------------------------------------------
// Misc.
// ------------------------------------------------------------------------------------------------

// parseTransaction parses a ton.Transaction into a *toncontracts.Transaction.
//
// It also returns a boolean indicating whether or not the returned error is
// toncontracts.ErrParse or toncontracts.ErrUnknownOp.
func (ob *Observer) parseTransaction(raw ton.Transaction) (*toncontracts.Transaction, bool, error) {
	tx, err := ob.repo.Gateway.ParseTransaction(raw)
	if err != nil {
		if errors.Is(err, toncontracts.ErrParse) || errors.Is(err, toncontracts.ErrUnknownOp) {
			return nil, true, err
		} else {
			return nil, false, errors.Wrap(err, "unexpected error") // should not happen
		}
	}

	if tx == nil {
		return nil, false, errors.New("unexpected nil value") // should not happen
	}

	return tx, false, nil
}

// voteInbound sends a VoteInbound message to Zetacore.
func (ob *Observer) voteInbound(ctx context.Context, tx *toncontracts.Transaction) error {
	logger := ob.Logger().Inbound.With().Fields(txLogFields(tx)).Logger()

	if tx.Operation == toncontracts.OpDonate { // no-op
		logger.Info().Msg("thank you rich folk for your donation")
		return nil
	}

	inbound, err := ob.newInbound(tx)
	if err != nil {
		return errors.Wrap(err, "unable to create the inbound")
	}

	if !inbound.isCompliant() {
		compliance.PrintComplianceLog(
			ob.Logger().Inbound,
			ob.Logger().Compliance,
			false,
			inbound.senderChain,
			rpc.TransactionHashToString(inbound.tx.Lt, ton.Bits256(inbound.tx.Hash())),
			inbound.sender.ToRaw(),
			inbound.receiver.Hex(),
			&inbound.coinType,
		)
		return nil
	}

	msg := inbound.intoVoteMessage()
	const retryGasLimit = zetacore.PostVoteInboundExecutionGasLimit
	_, err = ob.PostVoteInbound(ctx, msg, retryGasLimit)
	if err != nil {
		return errors.Wrap(err, "unable to vote for the inbound")
	}

	return nil
}

// TODO
func (ob *Observer) saveLastScannedTx(tx *toncontracts.Transaction) {
	logger := ob.Logger().Inbound.With().Fields(txLogFields(tx)).Logger()

	txHash := rpc.TransactionToHashString(tx.Transaction)
	ob.WithLastTxScanned(txHash)

	err := ob.WriteLastTxScannedToDB(txHash)
	if err != nil {
		logger.Error().Err(err).Msg("error calling WriteLastTxScannedToDB")
		return
	}

	logger.Info().Msg("call to WriteLastTxScannedToDB was successful")
}

// TODO
func txLogFields(tx *toncontracts.Transaction) map[string]any {
	return map[string]any{
		logs.FieldTx:    rpc.TransactionToHashString(tx.Transaction),
		"tx_is_inbound": tx.IsInbound(),
		"tx_op_code":    tx.Operation,
		"tx_exit_code":  tx.ExitCode,
	}
}

// ------------------------------------------------------------------------------------------------
// Inbound data structure
// ------------------------------------------------------------------------------------------------

// Inbound represents a TON inbound deposit.
type Inbound struct {
	tx *toncontracts.Transaction

	sender        ton.AccountID
	senderChain   int64
	receiver      eth.Address
	receiverChain int64

	coinType       coin.CoinType
	amount         math.Uint
	message        []byte
	isContractCall bool

	operatorAddress string
}

// newInbound creates an Inbound from a *toncontracts.Transaction.
func (ob *Observer) newInbound(tx *toncontracts.Transaction) (*Inbound, error) {
	inbound := &Inbound{
		tx:              tx,
		senderChain:     ob.Chain().ChainId,
		receiverChain:   ob.ZetacoreClient().Chain().ChainId,
		operatorAddress: ob.ZetacoreClient().GetKeys().GetOperatorAddress().String(),
	}

	switch tx.Operation {
	case toncontracts.OpDeposit:
		data, err := tx.Deposit()
		if err != nil {
			return nil, err
		}
		inbound.sender = data.Sender
		inbound.receiver = data.Recipient
		inbound.coinType = coin.CoinType_Gas
		inbound.amount = data.Amount
		inbound.message = []byte{}
		inbound.isContractCall = false
	case toncontracts.OpDepositAndCall:
		data, err := tx.DepositAndCall()
		if err != nil {
			return nil, err
		}
		inbound.sender = data.Sender
		inbound.receiver = data.Recipient
		inbound.coinType = coin.CoinType_Gas
		inbound.amount = data.Amount
		inbound.message = data.CallData
		inbound.isContractCall = true
	case toncontracts.OpCall:
		data, err := tx.Call()
		if err != nil {
			return nil, err
		}
		inbound.sender = data.Sender
		inbound.receiver = data.Recipient
		inbound.coinType = coin.CoinType_NoAssetCall
		inbound.amount = math.NewUint(0)
		inbound.message = data.CallData
		inbound.isContractCall = true
	default:
		return nil, fmt.Errorf("unknown operation %d", tx.Operation)
	}

	return inbound, nil
}

func (inbound *Inbound) isCompliant() bool {
	return !zetaclientconfig.ContainRestrictedAddress(
		inbound.receiver.Hex(),
		inbound.sender.ToRaw(),
		inbound.sender.ToHuman(false, false),
		inbound.sender.ToHuman(true, false),
	)
}

func (inbound *Inbound) intoVoteMessage() *types.MsgVoteInbound {
	const (
		seqno      = 0  // TON does not use sequential block numbers
		eventIndex = 0  // not applicable for TON
		asset      = "" // empty for gas coin
		gasLimit   = zetacore.PostVoteInboundCallOptionsGasLimit
	)

	var (
		inboundHash = rpc.TransactionToHashString(inbound.tx.Transaction)
		sender      = inbound.sender.ToRaw()
		receiver    = inbound.receiver.Hex()
	)

	return types.NewMsgVoteInbound(
		inbound.operatorAddress,
		sender,
		inbound.senderChain,
		sender,
		receiver,
		inbound.receiverChain,
		inbound.amount,
		hex.EncodeToString(inbound.message),
		inboundHash,
		seqno,
		gasLimit,
		inbound.coinType,
		asset,
		eventIndex,
		types.ProtocolContractVersion_V2,
		false, // unused
		types.InboundStatus_SUCCESS,
		types.ConfirmationMode_SAFE,
		types.WithCrossChainCall(inbound.isContractCall),
	)
}
