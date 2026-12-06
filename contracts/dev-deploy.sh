#!/usr/bin/env bash
# Stand up a complete local dev environment in one command: a fresh Anvil
# chain with the full deCDN protocol suite, a mock USDC, and a TOKEN budget
# for Anvil accounts #2-#4. Starts Anvil, deploys, then stays in the
# foreground tailing the node — Ctrl-C tears everything down.
#
# Usage:  ./dev-deploy.sh            # default port 8545
#         RPC_PORT=9545 ./dev-deploy.sh
#
# Overridable via env: RPC_PORT, K_WAD (burn share, 18 decimals), EPOCHS
# (epochs each operator budget covers).
set -euo pipefail

# Resolve paths relative to this script so it can be run from anywhere.
cd "$(dirname "${BASH_SOURCE[0]}")"

log() { echo "▸ $*" >&2; }
die() { echo "error: $*" >&2; exit 1; }

# --- Prerequisites -----------------------------------------------------------
for tool in anvil forge cast jq; do
  command -v "$tool" >/dev/null 2>&1 || die \
    "'$tool' not found on PATH. Install Foundry via foundryup: https://book.getfoundry.sh/getting-started/installation"
done

# --- Config ------------------------------------------------------------------
RPC_PORT="${RPC_PORT:-8545}"
RPC_URL="http://127.0.0.1:${RPC_PORT}"
CHAIN_ID=31337
MANIFEST="deployments/${CHAIN_ID}.json"
POOL_MANIFEST="deployments/${CHAIN_ID}-payment.json"

# Operator budgets: a 100 Mbps seat for EPOCHS epochs at K_WAD (1e-9 of
# supply per Mbps per epoch: 100 TOKEN per seat per epoch).
K_WAD="${K_WAD:-1000000000}"
EPOCHS="${EPOCHS:-26}"

# Anvil's deterministic dev accounts. LOCAL-ONLY — these private keys are
# public knowledge; never use them on a real chain.
#   #0 = deployer + INITIAL_TOKEN_HOLDER. It receives the 1B TOKEN at
#        genesis and sends the operator budgets.
ACC0_ADDR="0xf39Fd6e51aad88F6F4ce6aB8827279cffFb92266"
ACC0_KEY="0xac0974bec39a17e36ba4a6b4d238ff944bacb478cbed5efcae784d7bf4f2ff80"
ACC1_ADDR="0x70997970C51812dc3A010C7d01b50e0d17dc79C8" # EMERGENCY_MULTISIG
# #2-#4 receive an operator budget.
OPERATORS="0x3C44CdDdB6a900fa2b585dd299e03d12FA4293BC,0x90F79bf6EB2c4f870365E785982E1f101E93b906,0x15d34AAf54267DB7D7c367839AAf71A00a2C6A65"

# --- Clean stale manifest ----------------------------------------------------
# Anvil starts fresh each run, so a manifest from a prior run is meaningless
# and would trip DeployProtocol's ManifestAlreadyExists guard.
rm -f "$MANIFEST" "$POOL_MANIFEST"

# --- Start Anvil -------------------------------------------------------------
# Refuse if something already answers on the port. Otherwise our own anvil
# fails to bind and exits, but the foreign node keeps serving — the readiness
# poll passes, we deploy against a node we don't control, and `wait` returns
# immediately instead of holding the chain open.
if cast block-number --rpc-url "$RPC_URL" >/dev/null 2>&1; then
  die "something is already listening on ${RPC_URL}; stop it or run with RPC_PORT=<other port>"
fi

ANVIL_LOG=$(mktemp)
log "starting anvil on ${RPC_URL} (log: ${ANVIL_LOG})"
# Pin --chain-id so the manifest path (deployments/<block.chainid>.json) is
# guaranteed to match the CHAIN_ID we read back, regardless of anvil's default.
anvil --port "$RPC_PORT" --chain-id "$CHAIN_ID" >"$ANVIL_LOG" 2>&1 &
ANVIL_PID=$!
# Bash runs the EXIT trap on SIGINT/SIGTERM death too, so EXIT alone covers
# Ctrl-C and preserves the 130 exit status.
trap 'kill "$ANVIL_PID" 2>/dev/null || true; rm -f "$ANVIL_LOG"' EXIT

# Wait for the RPC to accept requests (bounded ~15s). Bail early if anvil
# already exited — e.g. the port is in use — so we surface that immediately
# instead of spinning the full timeout against a dead endpoint.
for _ in $(seq 1 30); do
  kill -0 "$ANVIL_PID" 2>/dev/null \
    || die "anvil exited during startup (port ${RPC_PORT} in use?):"$'\n'"$(tail -n 20 "$ANVIL_LOG")"
  if cast block-number --rpc-url "$RPC_URL" >/dev/null 2>&1; then break; fi
  sleep 0.5
done
cast block-number --rpc-url "$RPC_URL" >/dev/null 2>&1 \
  || die "anvil did not become ready on ${RPC_URL}:"$'\n'"$(tail -n 20 "$ANVIL_LOG")"

# --- Deploy mock USDC --------------------------------------------------------
log "deploying MintableUSDC mock"
USDC=$(forge create test/mocks/MintableUSDC.sol:MintableUSDC \
  --rpc-url "$RPC_URL" --private-key "$ACC0_KEY" --broadcast --json \
  | jq -r .deployedTo)
[[ "$USDC" =~ ^0x[0-9a-fA-F]{40}$ ]] || die "failed to deploy MintableUSDC"
log "USDC = $USDC"

# --- Deploy loopback CCTP ----------------------------------------------------
# The local chain is both the governance chain and the payment chain, so one
# LoopbackCctp plays CCTP V2 on both sides (domain 0). Testnet-only: it checks
# no attestation.
log "deploying LoopbackCctp"
CCTP=$(forge create testnet/LoopbackCctp.sol:LoopbackCctp \
  --rpc-url "$RPC_URL" --private-key "$ACC0_KEY" --broadcast --json \
  --constructor-args 0 \
  | jq -r .deployedTo)
[[ "$CCTP" =~ ^0x[0-9a-fA-F]{40}$ ]] || die "failed to deploy LoopbackCctp"
log "CCTP = $CCTP"

# --- Deploy protocol ---------------------------------------------------------
log "deploying governance-chain suite (DeployProtocol)"
# ADR 019 § Terms Acceptance — DeployProtocol requires a non-zero genesis
# operator-terms hash (OperatorRegistry rejects the zero sentinel). For local dev
# any non-zero placeholder is fine; production supplies keccak256(TERMS.md).
# DeployProtocol also requires INITIAL_VETTER (a deploy with no genesis
# VETTER_ROLE holder is a governance deadlock); the local deployer plays it.
# It requires LAUNCH_K (the burn share the operator budgets assume) and
# FEE_RECIPIENT (never the Timelock); the local deployer receives the fees.
USDC_ADDRESS="$USDC" \
CCTP_MESSAGE_TRANSMITTER="$CCTP" \
CCTP_TOKEN_MESSENGER="$CCTP" \
EMERGENCY_MULTISIG="$ACC1_ADDR" \
INITIAL_TOKEN_HOLDER="$ACC0_ADDR" \
INITIAL_VETTER="$ACC0_ADDR" \
LAUNCH_K="$K_WAD" \
FEE_RECIPIENT="$ACC0_ADDR" \
CURRENT_TERMS_HASH="${CURRENT_TERMS_HASH:-0x0000000000000000000000000000000000000000000000000000000000000001}" \
forge script script/DeployProtocol.s.sol:DeployProtocol \
  --rpc-url "$RPC_URL" --sender "$ACC0_ADDR" --private-key "$ACC0_KEY" --broadcast

[[ -f "$MANIFEST" ]] || die "protocol deploy did not write $MANIFEST"
TOKEN=$(jq -r '.contracts.Token // empty' "$MANIFEST")
[[ "$TOKEN" =~ ^0x[0-9a-fA-F]{40}$ ]] \
  || die "manifest $MANIFEST missing/invalid .contracts.Token (got: '${TOKEN:-<empty>}')"
RECEIVER=$(jq -r '.contracts.CctpSweepReceiver // empty' "$MANIFEST")
[[ "$RECEIVER" =~ ^0x[0-9a-fA-F]{40}$ ]] \
  || die "manifest $MANIFEST missing/invalid .contracts.CctpSweepReceiver"

# --- Deploy the payment pool -------------------------------------------------
log "deploying PaymentPool (DeployPaymentPool)"
USDC_ADDRESS="$USDC" \
CCTP_TOKEN_MESSENGER="$CCTP" \
SWEEP_RECIPIENT="$RECEIVER" \
PAUSER="$ACC1_ADDR" \
forge script script/DeployPaymentPool.s.sol:DeployPaymentPool \
  --rpc-url "$RPC_URL" --sender "$ACC0_ADDR" --private-key "$ACC0_KEY" --broadcast
[[ -f "$POOL_MANIFEST" ]] || die "pool deploy did not write $POOL_MANIFEST"

# --- List the pool as known ---------------------------------------------------
# A sweep earns vote weight only from a pool that governance lists in
# FeeRouter. The Timelock holds GOVERNANCE_ROLE; act as it on anvil.
POOL=$(jq -r '.contracts.PaymentPool // empty' "$POOL_MANIFEST")
FEE_ROUTER=$(jq -r '.contracts.FeeRouter // empty' "$MANIFEST")
TIMELOCK=$(jq -r '.contracts.TimelockController // empty' "$MANIFEST")
for v in POOL FEE_ROUTER TIMELOCK; do
  [[ "${!v}" =~ ^0x[0-9a-fA-F]{40}$ ]] || die "manifest missing/invalid address for $v"
done
log "listing PaymentPool $POOL as a known pool of $RECEIVER"
cast rpc anvil_impersonateAccount "$TIMELOCK" --rpc-url "$RPC_URL" >/dev/null
cast rpc anvil_setBalance "$TIMELOCK" 0xDE0B6B3A7640000 --rpc-url "$RPC_URL" >/dev/null
cast send "$FEE_ROUTER" "setKnownPool(address,uint32,address,bool)" "$RECEIVER" 0 "$POOL" true \
  --from "$TIMELOCK" --unlocked --rpc-url "$RPC_URL" >/dev/null
cast rpc anvil_stopImpersonatingAccount "$TIMELOCK" --rpc-url "$RPC_URL" >/dev/null
[ "$(cast call "$FEE_ROUTER" "isKnownPool(address,uint32,address)(bool)" "$RECEIVER" 0 "$POOL" \
  --rpc-url "$RPC_URL")" = "true" ] || die "FeeRouter does not list the pool ${POOL} as a known pool"

# --- Distribute operator budgets ---------------------------------------------
log "distributing TOKEN budgets to accounts #2-#4 (${EPOCHS} epochs at k=${K_WAD})"
TOKEN_ADDRESS="$TOKEN" \
OPERATORS="$OPERATORS" \
K_WAD="$K_WAD" \
EPOCHS="$EPOCHS" \
forge script script/DistributeToken.s.sol:DistributeToken \
  --rpc-url "$RPC_URL" --sender "$ACC0_ADDR" --private-key "$ACC0_KEY" --broadcast

# --- Summary + keep-alive ----------------------------------------------------
echo
echo "Local deCDN dev environment is up:"
echo "  RPC URL : ${RPC_URL}  (chain id ${CHAIN_ID})"
echo "  Deployer: ${ACC0_ADDR}  (holds 1B TOKEN)"
echo "  USDC    : ${USDC}"
echo "  CCTP    : ${CCTP}  (LoopbackCctp)"
jq -r '.contracts | to_entries[] | "  \(.key): \(.value)"' "$MANIFEST" "$POOL_MANIFEST"
echo
echo "Manifests: contracts/${MANIFEST}, contracts/${POOL_MANIFEST}"
echo "Press Ctrl-C to stop Anvil and tear down."

wait "$ANVIL_PID"
