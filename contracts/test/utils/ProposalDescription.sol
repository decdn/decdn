// SPDX-License-Identifier: MIT
pragma solidity 0.8.28;

import { Strings } from "@openzeppelin/contracts/utils/Strings.sol";

/// @notice Builds a proposal description that `DecdnGovernor.propose`
///         accepts: the text, then `#proposer=<address>` (ADR 009).
library ProposalDescription {
    function withProposer(string memory text, address proposer) internal pure returns (string memory) {
        return string.concat(text, "#proposer=", Strings.toHexString(proposer));
    }
}
