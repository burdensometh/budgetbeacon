import type { IngestIndex, ObservationSlice } from '../ingest/index.js';
import type { RecordedObservation } from '../ingest/model.js';
import type { Interval } from '../policy/calendar.js';
import { ExclusionIndex } from '../policy/intervals.js';
import type { Exclusion } from '../policy/model.js';
import { contributions } from './contributions.js';
import type { Contribution } from './contributions.js';

/**
 * A contribution paired with the single intake row that produced it. The pair
 * keeps the selection of a contribution identical whether a caller only needs
 * the counter/probe arithmetic or also the receipt and route evidence.
 */
export interface ObservedContribution {
  readonly row: Contribution;
  readonly input: RecordedObservation;
}

/** A contribution at one point in time with the contract's exemption verdict. */
export interface MarkedContribution extends Contribution {
  excluded: boolean;
}

/**
 * The single production contract that selects contributions and adjudicates
 * exclusions for budget accounting, window audit and incident impact.
 *
 * Every entry builds the same slice from the same earliest window bound and
 * runs the same `contributions` selection, so a counter increment crossing an
 * exemption boundary is the same contribution with the same verdict at the
 * same point in time in all three places. Exemption scopes are always evaluated
 * through one {@link ExclusionIndex} over half-open `[start, end)` spans.
 */
export class ContributionContract {
  readonly slice: ObservationSlice;
  private readonly observed: readonly ObservedContribution[];
  private readonly exclusions: readonly Exclusion[];
  private readonly indexes = new Map<Interval, ExclusionIndex>();

  private constructor(
    slice: ObservationSlice,
    observed: readonly ObservedContribution[],
    exclusions: readonly Exclusion[],
  ) {
    this.slice = slice;
    this.observed = observed;
    this.exclusions = exclusions;
  }

  /**
   * Reconstruct a contract from exactly the bound the multi-window evaluation
   * uses: the earliest window start through the budget's `asOf`. All three
   * production entries call this factory, so the selected rows are identical.
   */
  static forBudget(
    ingest: IngestIndex,
    service: string,
    maxGapMs: number,
    windows: readonly Interval[],
    asOf: number,
    exclusions: readonly Exclusion[],
  ): ContributionContract {
    const start = Math.min(...windows.map(row => row.start));
    return ContributionContract.fromSlice(
      ingest.slice(service, start, asOf),
      maxGapMs,
      exclusions,
    );
  }

  static fromSlice(
    slice: ObservationSlice,
    maxGapMs: number,
    exclusions: readonly Exclusion[],
  ): ContributionContract {
    const rows = contributions(slice, maxGapMs);
    const observed: ObservedContribution[] = rows.map((row, offset) => ({
      row,
      input: slice.rows[offset]!,
    }));
    return new ContributionContract(slice, observed, exclusions);
  }

  /** Number of intake rows (including anchors' predecessors) feeding the contract. */
  get inputRows(): number {
    return this.slice.inputCount;
  }

  /** All selected contributions in intake order, independent of any window. */
  all(): readonly ObservedContribution[] {
    return this.observed;
  }

  private indexFor(bounds: Interval): ExclusionIndex {
    let index = this.indexes.get(bounds);
    if (!index) {
      index = new ExclusionIndex(this.exclusions, bounds);
      this.indexes.set(bounds, index);
    }
    return index;
  }

  /** The single exemption predicate used by every production entry. */
  isExcluded(source: string, at: number, bounds: Interval): boolean {
    return this.indexFor(bounds).excludes(source, at);
  }

  /**
   * Contributions whose event time falls in a window's half-open
   * `[start, end)` span, each carrying the contract's exemption verdict for
   * that window. Window filtering happens after one shared selection pass.
   */
  inWindow(window: Interval): MarkedContribution[] {
    return this.observed
      .filter(({ row }) => row.at >= window.start && row.at < window.end)
      .map(({ row }) => ({ ...row, excluded: this.isExcluded(row.source, row.at, window) }));
  }

  /**
   * A contract over a different set of exclusion scopes but the same selected
   * contributions. Incident impact uses this to ask what the single incident
   * excludes versus what the remaining overlapping incidents exclude without
   * re-slicing or re-selecting any contribution.
   */
  scopedTo(exclusions: readonly Exclusion[]): ContributionContract {
    return new ContributionContract(this.slice, this.observed, exclusions);
  }
}
