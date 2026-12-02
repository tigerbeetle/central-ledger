/*****
 License
 --------------
 Copyright © 2020-2026 Mojaloop Foundation
 The Mojaloop files are made available by the Mojaloop Foundation under the Apache License, Version 2.0 (the "License") and you may not use these files except in compliance with the License. You may obtain a copy of the License at

 http://www.apache.org/licenses/LICENSE-2.0

 Unless required by applicable law or agreed to in writing, the Mojaloop files are distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the License for the specific language governing permissions and limitations under the License.

 Contributors
 --------------
 This is the official list of the Mojaloop project contributors for this file.
 Names of the original copyright holders (individuals or organizations)
 should be listed with a '*' in the first column. People who have
 contributed from an organization can be listed under the organization
 that actually holds the copyright for their contributions (see the
 Mojaloop Foundation for an example). Those individuals should have
 their names indented and be marked with a '-'. Email address can be added
 optionally within square brackets <email>.

 * TigerBeetle
 - Lewis Daly <lewis@tigerbeetle.com>
 --------------

 ******/

import assert from "node:assert"
import { BalanceSheet } from "../../domain/ledger/shared/reporter"
import {
  AccountCode,
  LedgerAccount,
  LegacyLedgerAccount,
  LegacyLimitItem,
} from "../../domain/ledger/shared/types"
import { Account, AccountFlag, Payment } from "./reference-shared"
import { minBigint } from "../util"


class AccountSet {
  // TODO: not sure what fidelity we need to model the individual accounts.
  public root: Account = new Account([])
  public deposit: Account = new Account([])
  public unrestricted: Account = new Account([AccountFlag.debitsMustNotExceedCredits])
  public restricted: Account = new Account([AccountFlag.debitsMustNotExceedCredits])
  public reserved: Account = new Account([AccountFlag.debitsMustNotExceedCredits])
  private _netDebitCap: bigint = ReferenceClearing.MAX_U128

  constructor (private dfspId: string) {}

  public getAccounts(): Array<Account> {
    return [
      this.root,
      this.deposit,
      this.unrestricted,
      this.restricted,
      this.reserved
    ]
  }

  public setNetDebitCap(amount: bigint): void {
    if (amount === this._netDebitCap) return
    this._netDebitCap = amount

    this._chessMoveNetDebitCap()
  }

  /**
   * Move all funds from restricted to unrestricted.
   */
  public sweepRestrictedToUnrestricted() {
    const amount = this.restricted.netCredits
    this.restricted.debit(amount)
    this.unrestricted.credit(amount)
  }

  /**
   * Perform the 'Chess Move' to cap the unrestricted account to the net debit cap amount.
   */
  public chessMoveNetDebitCap() {
    this._chessMoveNetDebitCap()
  }

  private _chessMoveNetDebitCap() {
    // Move all funds from restricted to unrestricted.
    const amountRestricted = this.restricted.netCredits
    this.restricted.debit(amountRestricted)
    this.unrestricted.credit(amountRestricted)

    // Get the balance of unrestricted.
    const amountUnrestricted = this.unrestricted.netCredits
    if (this._netDebitCap > amountUnrestricted) {
      // No need to move anything back to restricted, net debit cap is larger
      // than our unrestricted funds.
      return
    }

    // Move the remainder over the Net Debit Cap to restricted.
    const amountSweep = amountUnrestricted - this._netDebitCap
    assert(amountSweep >= 0n)
    this.unrestricted.debit(amountSweep)
    this.restricted.credit(amountSweep)
  }

  get netDebitCap() {
    return this._netDebitCap
  }

  /**
   * Returns the total amount the dfsp can withdraw. It's the smaller of 
   * (deposit.netDebits, (this.unrestricted.netCredits + this.restricted.netCredits))
   */
  get availableToWithdraw() {
    const debitSide = this.deposit.netDebits
    const creditSide = this.unrestricted.netCredits + this.restricted.netCredits
    
    return minBigint(debitSide, creditSide)
  }

  /**
   * Assert that the balance of the unrestricted account does not exceed the net debit cap.
   */
  public checkNetDebitCap(): void {
    if (this.unrestricted.netCredits > this.netDebitCap) {
      throw new Error(`Net debit cap violation for ${this.dfspId}. ` + 
        `unrestricted.netCredits=${this.unrestricted.netCredits} ` +
        `netDebitCap=${this.netDebitCap}`
      )
    }
  }

  public toDfspAccounts(now: Date): Array<LegacyLedgerAccount> {
    return [
      {
        id: 0n,
        ledgerAccountType: 'POSITION',
        currency: 'USD',
        isActive: true,
        value: Number(this.unrestricted.netCredits),
        reservedValue: 0,
        changedDate: now,
        createdDate: now,
      },
      {
        id: 1n,
        ledgerAccountType: 'SETTLEMENT',
        currency: 'USD',
        isActive: true,
        value: Number(this.deposit.netDebits),
        reservedValue: 0,
        changedDate: now,
        createdDate: now,
      }
    ]
  }

  public toDfspAccountsExtended(): Array<LedgerAccount> {
    const currency = 'USD'
    const zero = {
      creditsPending: 0n,
      creditsPosted: 0n,
      debitsPending: 0n,
      debitsPosted: 0n
    }

    return [
      {
        id: 0n,
        code: AccountCode.Deposit,
        currency,
        status: 'ENABLED',
        creditsPosted: this.deposit.creditsPosted,
        debitsPosted: this.deposit.debitsPosted,
        creditsPending: this.deposit.creditsPending,
        debitsPending: this.deposit.debitsPending,
      },
      {
        id: 1n,
        code: AccountCode.Unrestricted,
        currency,
        status: 'ENABLED',
        creditsPosted: this.unrestricted.creditsPosted,
        debitsPosted: this.unrestricted.debitsPosted,
        creditsPending: this.unrestricted.creditsPending,
        debitsPending: this.unrestricted.debitsPending,
      },
      { id: 2n, code: AccountCode.Unrestricted_Lock, currency, status: 'ENABLED', ...zero },
      {
        id: 3n,
        code: AccountCode.Restricted,
        currency,
        status: 'ENABLED',
        creditsPosted: this.restricted.creditsPosted,
        debitsPosted: this.restricted.debitsPosted,
        creditsPending: this.restricted.creditsPending,
        debitsPending: this.restricted.debitsPending,
      },
      {
        id: 4n,
        code: AccountCode.Reserved,
        currency,
        status: 'ENABLED',
        creditsPosted: this.reserved.creditsPosted,
        debitsPosted: this.reserved.debitsPosted,
        creditsPending: this.reserved.creditsPending,
        debitsPending: this.reserved.debitsPending,
      },
      { id: 5n, code: AccountCode.Committed_Outgoing, currency, status: 'ENABLED', ...zero },
      { id: 6n, code: AccountCode.Clearing_Credit, currency, status: 'ENABLED', ...zero },
      { id: 7n, code: AccountCode.Clearing_Setup, currency, status: 'ENABLED', ...zero },
      { id: 8n, code: AccountCode.Clearing_Limit, currency, status: 'ENABLED', ...zero },
    ]
  }
}

interface NetDebitCap {
  dfspId: string

  /**
   * Set to MAX_U128 for 'unlimited'.
   */
  amount: bigint
}


/**
 * Simplified reference model for clearing, with some support for lifecycle options.
 */
export default class ReferenceClearing {
  private control = new Account([])
  private dfsps: Record<string, AccountSet> = {}
  private pendingWithdraws: Record<number, { dfspId: string, amount: bigint }> = {}
  private pendingPayments: Record<number, Payment> = {}
  private pendingIdxWithdraw: number = 0
  private pendingIdxPay: number = 0

  private disabledDfsps: Set<string> = new Set()
  private disabledDfspAccounts: Set<string> = new Set()


  constructor(private ids: Array<string>) {
    this.ids.forEach(dfspId => this.dfsps[dfspId] = new AccountSet(dfspId))
  }

  /**
   * Deposit funds to a dfsp's account.
   */
  public deposit(dfspId: string, amount: bigint): void {
    // DR dfsp:Deposit CR dfsp:Unrestricted <amount>
    const dfsp = this.getDfsp(dfspId)
    this.checkOpen(dfspId)

    this.control.debit(0n)
    dfsp.root.credit(0n)
    dfsp.deposit.debit(amount)
    dfsp.unrestricted.credit(amount)
    dfsp.chessMoveNetDebitCap()

    this.checkBalances()
    this.checkNetDebitCaps()
  }

  /**
   * Prepare a withdrawal of funds from dfsps's account.
   */
  public withdrawPrepare(dfspId: string, amount: bigint): number {
    const dfsp = this.getDfsp(dfspId)
    this.checkOpen(dfspId)

    // Sweep balance from restricted to unrestricted.
    dfsp.sweepRestrictedToUnrestricted()
    this.control.debit(0n)
    dfsp.root.credit(0n)
    dfsp.unrestricted.debitPending(amount)
    dfsp.deposit.creditPending(amount)
    dfsp.chessMoveNetDebitCap()

    this.checkBalances()
    this.checkNetDebitCaps()

    const idx = this.pendingIdxWithdraw
    this.pendingIdxWithdraw += 1

    this.pendingWithdraws[idx] = {
      dfspId, amount
    }

    return idx
  }

  public withdrawCommit(id: number) {
    // Take the withdrawal id and post pending.
    const withdrawal = this.pendingWithdraws[id]
    assert(withdrawal)

    const { dfspId, amount } = withdrawal
    const dfsp = this.getDfsp(dfspId)
    this.checkOpen(dfspId)

    this.control.debit(0n)
    dfsp.root.credit(0n)
    dfsp.unrestricted.debitPostPending(amount)
    dfsp.deposit.creditPostPending(amount)
    this.checkBalances()
    this.checkNetDebitCaps()

    delete this.pendingWithdraws[id]
  }

  public withdrawAbort(idx: number) {
    // Take the withdrawal id and void pending.
    const withdrawal = this.pendingWithdraws[idx]
    assert(withdrawal)

    const { dfspId, amount } = withdrawal
    const dfsp = this.getDfsp(dfspId)
    // Don't need to check if it's active to abort a withdrawal.

    this.control.debit(0n)
    dfsp.root.credit(0n)
    dfsp.unrestricted.debitVoidPending(amount)
    dfsp.deposit.creditVoidPending(amount)
    dfsp.chessMoveNetDebitCap()

    this.checkBalances()
    this.checkNetDebitCaps()
    delete this.pendingWithdraws[idx]
  }

  public setNetDebitCap(netDebitCap: NetDebitCap) {
    const dfsp = this.getDfsp(netDebitCap.dfspId)
    dfsp.setNetDebitCap(netDebitCap.amount)

    this.checkBalances()
    this.checkNetDebitCaps()
  }

  public disableDfsp(dfspId: string) {
    this.getDfsp(dfspId)
    this.disabledDfsps.add(dfspId)
  }

  public enableDfsp(dfspId: string) {
    this.getDfsp(dfspId)
    this.disabledDfsps.delete(dfspId)
  }

  public disableAccount(dfspId: string) {
    this.getDfsp(dfspId)
    this.disabledDfspAccounts.add(dfspId)
  }

  public enableAccount(dfspId: string) {
    this.getDfsp(dfspId)
    this.disabledDfspAccounts.delete(dfspId)
  }

  public payPrepare(payment: Payment): number {
    const payer = this.getDfsp(payment.payer)
    const payee = this.getDfsp(payment.payee)
    this.checkOpen(payment.payer)
    this.checkOpen(payment.payee)

    payer.root.debitPending(1n)
    payee.root.creditPending(1n)
    payer.unrestricted.debit(payment.amount)
    payer.reserved.credit(payment.amount)

    const idx = this.pendingIdxPay
    this.pendingIdxPay += 1
    this.pendingPayments[idx] = payment

    this.checkBalances()
    this.checkNetDebitCaps()
    return idx
  }

  public payFulfil(id: number) {
    const payment = this.pendingPayments[id]
    assert(payment)

    const payer = this.getDfsp(payment.payer)
    const payee = this.getDfsp(payment.payee)

    payer.root.debitPostPending(1n)
    payee.root.creditPostPending(1n)
    payer.reserved.debit(payment.amount)
    payee.unrestricted.credit(payment.amount)
    payee.chessMoveNetDebitCap()

    this.checkBalances()
    this.checkNetDebitCaps()
    delete this.pendingPayments[id]
  }

  public payAbort(id: number) {
    const payment = this.pendingPayments[id]
    assert(payment)

    const payer = this.getDfsp(payment.payer)
    const payee = this.getDfsp(payment.payee)

    payer.root.debitVoidPending(1n)
    payee.root.creditVoidPending(1n)
    payer.reserved.debit(payment.amount)
    payer.unrestricted.credit(payment.amount)
    payer.chessMoveNetDebitCap()

    this.checkBalances()
    this.checkNetDebitCaps()
    delete this.pendingPayments[id]
  }

  public getBalance(dfspId: string): AccountSet {
    return this.getDfsp(dfspId)
  }

  private getDfsp(dfspId: string): AccountSet {
    const dfsp = this.dfsps[dfspId]
    assert(dfsp, `No dfsp '${dfspId}' found.`)
    return dfsp
  }

  private checkOpen(dfspId: string) {
    if (this.disabledDfsps.has(dfspId)) throw new Error(`Dfsp closed: ${dfspId}`)
    if (this.disabledDfspAccounts.has(dfspId)) throw new Error(`Dfsp account closed: ${dfspId}`)
  }

  /**
   * Sum of debits must equal sum of credits.
   */
  private checkBalances(): void {
    let sumDebitsPending = 0n
    let sumCreditsPending = 0n
    let sumDebitsPosted = 0n
    let sumCreditsPosted = 0n

    const allAccounts: Array<Account> = [
      this.control
    ]

    Object.values(this.dfsps).forEach(accountSet => {
      const accounts = accountSet.getAccounts()
      allAccounts.push(...accounts)
    })

    allAccounts.forEach(account => {
      sumDebitsPending += account.debitsPending
      sumCreditsPending += account.creditsPending
      sumDebitsPosted += account.debitsPosted
      sumCreditsPosted += account.creditsPosted
    })

    assert.equal(sumDebitsPosted, sumCreditsPosted)
    assert.equal(sumDebitsPending, sumCreditsPending)
  }

  /**
   * The funds in unrestricted must never exceed the net debit cap.
   */
  private checkNetDebitCaps(): void {
    Object.values(this.dfsps).map(accountSet => accountSet.checkNetDebitCap())
  }

  /**
    * Build a balance sheet that we can compare to the fuzzer's balance sheet.
    */
  public balanceSheet(now: Date): BalanceSheet {
    const dfspAccounts: Record<string, Array<LegacyLedgerAccount>> = {}
    const netDebitCaps: Record<string, Array<LegacyLimitItem>> = {}
    const dfspAccountsExtended: Record<string, Array<LedgerAccount>> = {}

    for (const dfspId of this.ids) {
      const accountSet = this.dfsps[dfspId]
      dfspAccounts[dfspId] = accountSet.toDfspAccounts(now)
      dfspAccountsExtended[dfspId] = accountSet.toDfspAccountsExtended()
      netDebitCaps[dfspId] = []
    }

    return new BalanceSheet({
      generatedAt: now,
      dfspAccounts,
      netDebitCaps,
      dfspAccountsExtended,
      currencyConfigs: [{
        currency: 'USD',
        assetScale: 2,
        idOperation: 101,
        idControl: 102,
        settlementBalance: 900n
      }],
    })
  }

  public static MAX_U128 = 2n ** 128n - 1n
}
