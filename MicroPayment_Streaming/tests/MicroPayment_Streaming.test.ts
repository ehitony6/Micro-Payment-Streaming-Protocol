import { describe, expect, it, beforeEach } from "vitest";

const accounts = simnet.getAccounts();
const deployer = accounts.get("deployer")!;
const sender = accounts.get("wallet_1")!;
const recipient = accounts.get("wallet_2")!;

describe("Micro-Payment Streaming Protocol", () => {
  beforeEach(() => {
    simnet.setEpoch("3.0");
  });

  it("should update timestamp", () => {
    const timestamp = 1000000;
    const response = simnet.callPublicFn(
      "MicroPayment_Streaming",
      "update-timestamp",
      [Cl.uint(timestamp)],
      deployer
    );
    expect(response.result).toBeOk(Cl.bool(true));

    const currentTime = simnet.callReadOnlyFn(
      "MicroPayment_Streaming",
      "get-current-timestamp",
      [],
      deployer
    );
    expect(currentTime.result).toBeUint(timestamp);
  });

  it("should create a payment stream", () => {
    // Set initial timestamp
    simnet.callPublicFn(
      "MicroPayment_Streaming",
      "update-timestamp",
      [Cl.uint(1000000)],
      deployer
    );

    // Create stream: 10 STX per second for 100 seconds = 1000 STX total
    const amountPerSecond = 10_000000; // 10 STX in microSTX
    const duration = 100;
    
    const response = simnet.callPublicFn(
      "MicroPayment_Streaming",
      "create-stream",
      [
        Cl.principal(recipient),
        Cl.uint(amountPerSecond),
        Cl.uint(duration)
      ],
      sender
    );
    
    expect(response.result).toBeOk(Cl.uint(0)); // First stream ID is 0

    // Verify stream was created
    const streamDetails = simnet.callReadOnlyFn(
      "MicroPayment_Streaming",
      "get-stream",
      [Cl.uint(0)],
      sender
    );
    
    expect(streamDetails.result).toBeSome();
  });

  it("should calculate withdrawable amount correctly", () => {
    // Set initial timestamp
    simnet.callPublicFn(
      "MicroPayment_Streaming",
      "update-timestamp",
      [Cl.uint(1000000)],
      deployer
    );

    // Create stream: 10 STX per second for 100 seconds
    const amountPerSecond = 10_000000;
    const duration = 100;
    
    simnet.callPublicFn(
      "MicroPayment_Streaming",
      "create-stream",
      [
        Cl.principal(recipient),
        Cl.uint(amountPerSecond),
        Cl.uint(duration)
      ],
      sender
    );

    // Advance time by 50 seconds
    simnet.callPublicFn(
      "MicroPayment_Streaming",
      "update-timestamp",
      [Cl.uint(1000050)],
      deployer
    );

    // Check withdrawable amount (should be 50 seconds * 10 STX = 500 STX)
    const withdrawable = simnet.callReadOnlyFn(
      "MicroPayment_Streaming",
      "get-withdrawable-amount",
      [Cl.uint(0)],
      recipient
    );
    
    expect(withdrawable.result).toBeOk(Cl.uint(50 * amountPerSecond));
  });

  it("should allow recipient to withdraw from stream", () => {
    // Setup
    simnet.callPublicFn(
      "MicroPayment_Streaming",
      "update-timestamp",
      [Cl.uint(1000000)],
      deployer
    );

    const amountPerSecond = 10_000000;
    const duration = 100;
    
    simnet.callPublicFn(
      "MicroPayment_Streaming",
      "create-stream",
      [
        Cl.principal(recipient),
        Cl.uint(amountPerSecond),
        Cl.uint(duration)
      ],
      sender
    );

    // Advance time by 30 seconds
    simnet.callPublicFn(
      "MicroPayment_Streaming",
      "update-timestamp",
      [Cl.uint(1000030)],
      deployer
    );

    // Withdraw
    const withdrawResponse = simnet.callPublicFn(
      "MicroPayment_Streaming",
      "withdraw-from-stream",
      [Cl.uint(0)],
      recipient
    );
    
    expect(withdrawResponse.result).toBeOk(Cl.uint(30 * amountPerSecond));
  });

  it("should not allow non-recipient to withdraw", () => {
    // Setup
    simnet.callPublicFn(
      "MicroPayment_Streaming",
      "update-timestamp",
      [Cl.uint(1000000)],
      deployer
    );

    simnet.callPublicFn(
      "MicroPayment_Streaming",
      "create-stream",
      [
        Cl.principal(recipient),
        Cl.uint(10_000000),
        Cl.uint(100)
      ],
      sender
    );

    // Try to withdraw as sender (not recipient)
    const withdrawResponse = simnet.callPublicFn(
      "MicroPayment_Streaming",
      "withdraw-from-stream",
      [Cl.uint(0)],
      sender
    );
    
    expect(withdrawResponse.result).toBeErr(Cl.uint(102)); // err-unauthorized
  });

  it("should allow sender to cancel stream", () => {
    // Setup
    simnet.callPublicFn(
      "MicroPayment_Streaming",
      "update-timestamp",
      [Cl.uint(1000000)],
      deployer
    );

    const amountPerSecond = 10_000000;
    const duration = 100;
    
    simnet.callPublicFn(
      "MicroPayment_Streaming",
      "create-stream",
      [
        Cl.principal(recipient),
        Cl.uint(amountPerSecond),
        Cl.uint(duration)
      ],
      sender
    );

    // Advance time by 40 seconds
    simnet.callPublicFn(
      "MicroPayment_Streaming",
      "update-timestamp",
      [Cl.uint(1000040)],
      deployer
    );

    // Cancel stream
    const cancelResponse = simnet.callPublicFn(
      "MicroPayment_Streaming",
      "cancel-stream",
      [Cl.uint(0)],
      sender
    );
    
    expect(cancelResponse.result).toBeOk(Cl.bool(true));

    // Verify stream is inactive
    const stream = simnet.callReadOnlyFn(
      "MicroPayment_Streaming",
      "get-stream",
      [Cl.uint(0)],
      sender
    );
    
    const streamData = stream.result.expectSome();
    expect(Cl.prettyPrint(streamData)).toContain("active: false");
  });

  it("should prevent creating stream with invalid parameters", () => {
    simnet.callPublicFn(
      "MicroPayment_Streaming",
      "update-timestamp",
      [Cl.uint(1000000)],
      deployer
    );

    // Try to create stream with 0 amount per second
    const response1 = simnet.callPublicFn(
      "MicroPayment_Streaming",
      "create-stream",
      [
        Cl.principal(recipient),
        Cl.uint(0),
        Cl.uint(100)
      ],
      sender
    );
    
    expect(response1.result).toBeErr(Cl.uint(104)); // err-invalid-params

    // Try to create stream with 0 duration
    const response2 = simnet.callPublicFn(
      "MicroPayment_Streaming",
      "create-stream",
      [
        Cl.principal(recipient),
        Cl.uint(10_000000),
        Cl.uint(0)
      ],
      sender
    );
    
    expect(response2.result).toBeErr(Cl.uint(104)); // err-invalid-params
  });
});