import { describe, it } from 'node:test'
import PRNG from '../prng'
import assert from 'node:assert'
import { loggerFactory } from '@mojaloop/central-services-logger/src/contextLogger'
import MockClock, { Clock } from '../mock-clock'
import { envOrDefaultNumber, pastDate } from '../util'
import ReferenceSettlement, { OptionsSettlement, Payment } from './reference-settlement'
import { Snapshot } from '../snapshot'

const logger = loggerFactory()

describe('reference-settlement', () => {
  it('is internally consistent', () => {
    const stepsMax = envOrDefaultNumber('STEPS_MAX', 5000)
    const seed = envOrDefaultNumber('SEED', Math.floor(Math.random() * 1e8))
    const prng = new PRNG(seed)
    const clock = new MockClock(prng, new Date('2026-01-01'))
    const options: FuzzOptions = {
      stepsMax
    }
    const fuzz = new ReferenceSettlementFuzzer(options, prng, clock)

    fuzz.run()
  })

  it('demo scenario with reset positions.', () => {
    const dfspIds = [`dfsp_a`, `dfsp_b`, `dfsp_c`, `dfsp_d`]
    const model = new ReferenceSettlement(dfspIds)

    // 1. Initial Deposits.
    console.log('1. Initial Deposits.')
    model.deposit('dfsp_a', 10_000n)
    model.deposit('dfsp_b', 10_000n)
    model.deposit('dfsp_c', 10_000n)
    model.deposit('dfsp_d', 10_000n)

    Snapshot.from(`---
    dfsp_a (USD)                      DR          CR
    ────────────────────────────────────────────────
        asset:Deposit             100.00            
    liability:Unrestricted                    100.00
    liability:Restricted                            
    liability:Reserved                              
    
    dfsp_b (USD)                      DR          CR
    ────────────────────────────────────────────────
        asset:Deposit             100.00            
    liability:Unrestricted                    100.00
    liability:Restricted                            
    liability:Reserved                              
    
    dfsp_c (USD)                      DR          CR
    ────────────────────────────────────────────────
        asset:Deposit             100.00            
    liability:Unrestricted                    100.00
    liability:Restricted                            
    liability:Reserved                              
    
    dfsp_d (USD)                      DR          CR
    ────────────────────────────────────────────────
        asset:Deposit             100.00            
    liability:Unrestricted                    100.00
    liability:Restricted                            
    liability:Reserved                              
    
    `).checkStringUnwrap(model.balanceSheet(new Date(0)).toTAccounts(dfspIds, ['USD']))

    // 2. Some Payments.
    console.log('2. Some Payments.')
    model.pay({ payer: 'dfsp_a', payee: 'dfsp_b', amount: 5_000n, ts: new Date(5)})
    model.pay({ payer: 'dfsp_b', payee: 'dfsp_c', amount: 5_000n, ts: new Date(6)})
    model.pay({ payer: 'dfsp_c', payee: 'dfsp_d', amount: 15_000n, ts: new Date(16)})

    Snapshot.from(`---
    dfsp_a (USD)                      DR          CR
    ────────────────────────────────────────────────
        asset:Deposit             100.00            
    liability:Unrestricted                     50.00
    liability:Restricted                            
    liability:Reserved                              
    
    dfsp_b (USD)                      DR          CR
    ────────────────────────────────────────────────
        asset:Deposit             100.00            
    liability:Unrestricted                    100.00
    liability:Restricted                            
    liability:Reserved                              
    
    dfsp_c (USD)                      DR          CR
    ────────────────────────────────────────────────
        asset:Deposit             100.00            
    liability:Unrestricted                          
    liability:Restricted                            
    liability:Reserved                              
    
    dfsp_d (USD)                      DR          CR
    ────────────────────────────────────────────────
        asset:Deposit             100.00            
    liability:Unrestricted                    250.00
    liability:Restricted                            
    liability:Reserved                              
    
    `).checkStringUnwrap(model.balanceSheet(new Date(0)).toTAccounts(dfspIds, ['USD']))

    console.log('3. Fail to settle first 2 payments.')
    // Net obligations are {
    //   dfsp_a: { direction: 'OWING', amount: 5000n },
    //   dfsp_b: { direction: 'NONE' },
    //   dfsp_c: { direction: 'OWED', amount: 5000n },
    //   dfsp_d: { direction: 'NONE' }
    // }
    try {
      // This fails, as C has already spent funds in the third payment.
      model.settle({resetPositions: true, windows: [[new Date(0), new Date(10)]]})
    } catch (err: any) {
      assert.match(err.message, /^debits must not exceed credits.*/)
    }

    console.log('4. Settle first 2 payments.')
    // This succeeds, as we don't try and withdraw funds from `dfsp_c` who has already
    // committed them. 
    model.settle({ resetPositions: false, windows: [[new Date(0), new Date(10)]] })

    Snapshot.from(`---
    dfsp_a (USD)                      DR          CR
    ────────────────────────────────────────────────
        asset:Deposit              50.00            
    liability:Unrestricted                    100.00
    liability:Restricted                            
    liability:Reserved                              
    
    dfsp_b (USD)                      DR          CR
    ────────────────────────────────────────────────
        asset:Deposit             100.00            
    liability:Unrestricted                    100.00
    liability:Restricted                            
    liability:Reserved                              
    
    dfsp_c (USD)                      DR          CR
    ────────────────────────────────────────────────
        asset:Deposit             200.00            
    liability:Unrestricted                          
    liability:Restricted                            
    liability:Reserved                              
    
    dfsp_d (USD)                      DR          CR
    ────────────────────────────────────────────────
        asset:Deposit             100.00            
    liability:Unrestricted                    250.00
    liability:Restricted                            
    liability:Reserved                              
    
    `).checkStringUnwrap(model.balanceSheet(new Date(0)).toTAccounts(dfspIds, ['USD']))
  })
})

interface FuzzOptions {
  /**
   * How many steps the fuzzer should take.
   */
  stepsMax: number
}

type ActionName =
  | 'deposit'
  | 'withdraw'
  | 'pay'
  | 'settle'

class ReferenceSettlementFuzzer {
  private step = 1
  private readonly stepsMax: number
  private weights: Record<string, number> = {}
  private model: ReferenceSettlement
  private dfspIds: Array<string>

  constructor(
    private options: FuzzOptions,
    private prng: PRNG,
    private clock: Clock
  ) {
    assert(options.stepsMax)
    this.stepsMax = options.stepsMax

    // Generate dfsp ids sequentially.
    // this.dfspIds = PRNG.randomDfsps(this.prng.intExclusive(200))
    this.dfspIds = PRNG.randomDfsps(this.prng.intExclusive(20))
    this.model = new ReferenceSettlement(this.dfspIds)

    this.applyWeights()
  }

  private applyWeights() {
    this.weights = {
      ...this.weights,
      deposit: 1,
      withdraw: 1,
      pay: 10,
      settle: 4
    }
  }

  public run() {
    logger.warn(`ReferenceSettlementFuzzer.run() running:`)
    logger.warn(`\tSEED      = ${this.prng.seed}`)
    logger.warn(`\tSTEPS_MAX = ${this.stepsMax} `)

    try {
      while (this.step <= this.stepsMax) {
        this.doStep()
        this.clock.tick()

        this.step += 1
      }
    } catch (err: any) {
      logger.error(`ReferenceSettlementFuzzer.run() died on step: ${this.step}.`)
      logger.error(`Error: ${err.message}\nStack: ${err.stack}`)
      logger.error(`ReferenceSettlementFuzzer.run() rerun with SEED=${this.prng.seed}`)
      throw err
    }

    logger.warn(`Summary:`)

  }

  private doStep() {
    this.randomAction()()
    this.clock.tick()
  }

  private randomAction(): () => void {
    const table = PRNG.generateWeightedChoiceTable<ActionName>(this.weights)
    const action = this.prng.randomElementFrom(table)
    return this.actions[action]
  }

  private actions: Record<ActionName, () => void> = {
    deposit: () => this.deposit(),
    withdraw: () => this.withdraw(),
    pay: () => this.pay(),
    settle: () => this.settle()
  }

  private deposit() {
    const dfspId = this.randomDfsp()
    const amountDeposit = this.prng.intExclusive(100000)
    this.model.deposit(dfspId, BigInt(amountDeposit))
  }

  private withdraw() {
    const dfspId = this.randomDfsp()
    const balance = this.model.getBalance(dfspId)
    const availableDeposit = balance.deposit.netDebits
    const availableUnrestricted = balance.unrestricted.netCredits
    const availableMin = availableDeposit < availableUnrestricted ? availableDeposit : availableUnrestricted
    if (availableMin === 0n) return

    // Can withdraw up to the netDebit amount.
    const amount = this.prng.intExclusive(Number(availableMin))
    this.model.withdraw(dfspId, BigInt(amount))
  }

  private pay() {
    const [payer, payee] = this.randomDfspPair()
    const balancePayer = this.model.getBalance(payer)

    // Payer can send up to their unrestricted net credit amount.
    const availableDeposit = balancePayer.deposit.netDebits
    const availableUnrestricted = balancePayer.unrestricted.netCredits
    const availableMin = availableDeposit < availableUnrestricted ? availableDeposit : availableUnrestricted
    if (availableMin === 0n) return

    const amount = this.prng.intExclusive(Number(availableMin))
    const payment: Payment = {
      payer,
      payee,
      amount: BigInt(amount),
      ts: this.clock.now
    }
    this.model.pay(payment)
  }

  private settle() {
    const unit = this.prng.randomElementWeighted(
      ['ms', 's', 'm', 'h', 'd'],
      [100, 60, 12, 5, 1],
    ) as Parameters<typeof pastDate>[1]
    const amount = this.prng.intExclusive(3) + 1
    const close = pastDate(amount, unit, this.clock.now)
    const open = pastDate(amount, unit, close)
    // const close = this.clock.now
    // const open = new Date(0)

    // TODO: come up with more complicated windows later on!
    const optionsSettlement: OptionsSettlement = {
      resetPositions: true,
      windows: [
        [open, close]
      ]
    }
    console.log('settling windows: ', optionsSettlement.windows)
    console.log(this.model.balanceSheet(this.clock.now).toTAccounts(this.dfspIds, ['USD']))
    this.model.settle(optionsSettlement)
  }

  private randomDfsp(): string {
    return this.prng.randomElementFrom(this.dfspIds)
  }

  private randomDfspPair(): [string, string] {
    return this.prng.randomSampleFrom(this.dfspIds, 2) as [string, string]
  }
}
