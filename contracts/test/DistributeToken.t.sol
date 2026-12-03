// SPDX-License-Identifier: MIT
pragma solidity 0.8.28;

import { Test } from "forge-std/Test.sol";

import { DistributeToken } from "../script/DistributeToken.s.sol";
import { Token } from "../src/Token.sol";
import { BetaToken } from "../src/BetaToken.sol";

/// @notice `distribute` calls the token from the script contract, so each
///         test makes the script instance the token holder (and, for the
///         `BetaToken`, its distributor).
contract DistributeTokenTest is Test {
    DistributeToken internal script;

    uint256 internal constant SUPPLY = 1_000_000_000e18;
    /// @dev k = 1e-9: with a 1B supply one Mbps burns 1 TOKEN per epoch.
    uint256 internal constant K_WAD = 1e9;

    function setUp() public {
        script = new DistributeToken();
    }

    function _ops(uint256 n) internal pure returns (address[] memory ops) {
        ops = new address[](n);
        for (uint256 i = 0; i < n; i++) {
            ops[i] = address(uint160(0x7000 + i));
        }
    }

    // -----------------------------------------------------------------
    // budget
    // -----------------------------------------------------------------

    /// 100 Mbps × 1 TOKEN per Mbps per epoch × 10 epochs × 1.25.
    function test_budget_launchExample() public view {
        assertEq(script.budget(SUPPLY, K_WAD, 10, 2500), 1250e18);
    }

    function test_budget_zeroBufferIsTheBareBurn() public view {
        assertEq(script.budget(SUPPLY, K_WAD, 4, 0), 400e18);
    }

    function test_budget_followsSupply() public view {
        assertEq(script.budget(SUPPLY / 2, K_WAD, 10, 0), 500e18, "half the supply, half the burn");
    }

    function testFuzz_budget_matchesFormula(uint96 supply, uint64 kWad, uint16 epochs, uint16 bufferBps) public view {
        vm.assume(kWad != 0 && epochs != 0);
        uint256 perEpoch = 100 * uint256(kWad) * uint256(supply) / 1e18;
        uint256 expected = perEpoch * epochs * (10_000 + uint256(bufferBps)) / 10_000;
        assertEq(script.budget(supply, kWad, epochs, bufferBps), expected);
    }

    function test_budget_revertsOnZeroK() public {
        vm.expectRevert(DistributeToken.ZeroParameter.selector);
        script.budget(SUPPLY, 0, 10, 2500);
    }

    function test_budget_revertsOnZeroEpochs() public {
        vm.expectRevert(DistributeToken.ZeroParameter.selector);
        script.budget(SUPPLY, K_WAD, 0, 2500);
    }

    // -----------------------------------------------------------------
    // distribute
    // -----------------------------------------------------------------

    function test_distribute_token() public {
        Token token = new Token(address(script));
        address[] memory ops = _ops(3);
        uint256 amount = script.budget(token.totalSupply(), K_WAD, 10, 2500);

        script.distribute(address(token), ops, amount, false);

        for (uint256 i = 0; i < ops.length; i++) {
            assertEq(token.balanceOf(ops[i]), amount, "each operator gets one budget");
        }
        assertEq(token.balanceOf(address(script)), SUPPLY - 3 * amount, "holder debited");
    }

    function test_distribute_betaTokenListsThenSends() public {
        BetaToken beta = new BetaToken(address(script));
        address[] memory ops = _ops(2);
        uint256 amount = script.budget(beta.totalSupply(), K_WAD, 10, 2500);

        script.distribute(address(beta), ops, amount, true);

        for (uint256 i = 0; i < ops.length; i++) {
            assertTrue(beta.listed(ops[i]), "listed");
            assertEq(beta.balanceOf(ops[i]), amount, "budget");
        }
    }

    /// Without `betaList` the beta token refuses a send to an unlisted operator.
    function test_distribute_betaTokenWithoutListingReverts() public {
        BetaToken beta = new BetaToken(address(script));
        address[] memory ops = _ops(1);
        vm.expectRevert(abi.encodeWithSelector(BetaToken.TransferNotAllowed.selector, address(script), ops[0]));
        script.distribute(address(beta), ops, 1e18, false);
    }

    /// Listing needs the distributor: a script that is not the beta
    /// distributor cannot list.
    function test_distribute_betaListByNonDistributorReverts() public {
        BetaToken beta = new BetaToken(makeAddr("distributor"));
        vm.expectRevert(BetaToken.NotDistributor.selector);
        script.distribute(address(beta), _ops(1), 1e18, true);
    }

    function test_distribute_revertsOnEmptyList() public {
        Token token = new Token(address(script));
        vm.expectRevert(DistributeToken.BadOperatorList.selector);
        script.distribute(address(token), new address[](0), 1e18, false);
    }

    function test_distribute_revertsOnZeroAddress() public {
        Token token = new Token(address(script));
        address[] memory ops = _ops(3);
        ops[2] = address(0);
        vm.expectRevert(DistributeToken.BadOperatorList.selector);
        script.distribute(address(token), ops, 1e18, false);
    }

    // -----------------------------------------------------------------
    // run
    // -----------------------------------------------------------------

    /// `run` reads its env, sizes the budget from the live supply, and sends
    /// it from the broadcaster.
    function test_run_distributesFromEnv() public {
        address broadcaster = DEFAULT_SENDER;
        BetaToken beta = new BetaToken(broadcaster);

        vm.setEnv("TOKEN_ADDRESS", vm.toString(address(beta)));
        vm.setEnv(
            "OPERATORS",
            string.concat(vm.toString(address(uint160(0x7000))), ",", vm.toString(address(uint160(0x7001))))
        );
        vm.setEnv("K_WAD", vm.toString(K_WAD));
        vm.setEnv("EPOCHS", "10");
        vm.setEnv("BUFFER_BPS", "2500");
        vm.setEnv("BETA_LIST", "true");

        uint256 perOperator = script.run();

        assertEq(perOperator, 1250e18);
        assertEq(beta.balanceOf(address(uint160(0x7000))), 1250e18);
        assertEq(beta.balanceOf(address(uint160(0x7001))), 1250e18);
        assertTrue(beta.listed(address(uint160(0x7001))));
        assertEq(beta.balanceOf(broadcaster), SUPPLY - 2500e18);
    }
}
