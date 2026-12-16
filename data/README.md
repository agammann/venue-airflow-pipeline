# Spokane Arena merchandise records

[Spokane Public Facilities District, 2015 Year End Report, printed page 47](https://www.spokanepfd.org/documents/2015yer.pdf#page=26) is the source for [merchandise.csv](merchandise.csv). The file covers all 26 event entries in the arena merchandise table. It is a historical snapshot. It contains no customer records, ticket sales or bank transactions.

## From the report to PostgreSQL

Dates use the 2015 report year and ISO format. Event names preserve the merchandise table's wording. The five rows labeled Shock are distinct games on different dates. Each combination of date and name identifies one row in this table.

The CSV contains the following selected columns. Amounts are **whole US dollars** as printed. A blank or dash in an amount column becomes an empty CSV field and a SQL `NULL`. Thousands separators and currency symbols are removed.

| Field | Meaning |
| --- | --- |
| `cash_usd`, `card_usd` | Merchandise sales by payment method |
| `gross_usd`, `net_usd` | Gross and net sales as reported |
| `tax_usd`, `card_fee_usd`, `security_usd` | Sales tax, credit card fee and bootleg security deduction |
| `terms` | Terms as printed, with multiple lines joined by a space |
| `seller_usd` | Amount due to the seller |
| `arena_usd` | Total due to the arena |

The table's two intermediate columns identifying who owes money to the arena are omitted. The file carries the published amount due to the arena directly. It does not infer a payment from the terms or confirm that money changed hands.

## How to read the differences

The [reconciliation report](../reports/reconciliation.csv) compares figures within each row. It treats missing components as zero **only in the arithmetic**. The two buyouts have no reported gross or net sales, so both comparisons stay blank.

- `tender_delta_usd` equals cash plus card sales minus reported gross. The Eric Church row differs by $1.
- `net_delta_usd` equals reported gross minus tax, card fee, security and reported net. Miranda Lambert and Volbeat each differ by −$1. Five Finger Death Punch differs by +$1.
- Each of the five Shock rows has a $7,500 net difference. The [team statement on page 52](https://www.spokanepfd.org/documents/2015yer.pdf#page=29) corroborates the amounts due to the arena for these games. The merchandise table does not explain the differences. The pipeline records no additional deductions.

The district also prints a total line. The pipeline stores only the event rows to avoid counting the totals twice.

| Measure | Sum of reported rows | Printed total | Rows minus total |
| --- | ---: | ---: | ---: |
| Gross sales | $1,232,270 | $1,232,269 | +$1 |
| Net sales | $1,077,932 | $1,077,930 | +$2 |
| Due to arena | $150,056 | $150,058 | −$2 |

These comparisons describe the published data. The separate [settlement import](../README.md#import-your-own-settlements) requires an exact balance in cents.
