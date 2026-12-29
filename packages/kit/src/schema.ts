import type {
	ColumnSpec,
	ColumnStorageType,
	ColumnApplicationType,
	EmbeddingSource,
	TableSpec,
	IndexSpec,
	ForeignKeySpec,
	UniqueSpec,
	CheckSpec
} from './types.js';
import type { DefaultValue } from './defaults.js';

export type ColumnOptions = {
	id?: number;
	nullable?: boolean;
	primaryKey?: boolean;
	default?: DefaultValue;
	generated?: 'uuid' | 'now';
	enumValues?: string[];
	check?: (value: unknown) => boolean | string;
	min?: number;
	max?: number;
	minLength?: number;
	maxLength?: number;
	regex?: RegExp;
	/** Embedding generation source (only for `embedding` columns). */
	embeddingSource?: EmbeddingSource;
	/** Encrypt this column's payload at rest (requires an encrypted database). */
	encrypted?: boolean;
	/** Encrypt but keep queryable via deterministic tokens (encrypted database). */
	encryptedIndexable?: boolean;
};

type OptsNull<TOpts extends ColumnOptions> = TOpts extends { nullable: true } ? true : false;
type OptsDefault<TOpts extends ColumnOptions> = TOpts extends { default: infer D }
	? Exclude<D, undefined>
	: null;
type OptsGenerated<TOpts extends ColumnOptions> = TOpts extends { generated: infer G }
	? Exclude<G, undefined>
	: null;

export function column<
	const TName extends string,
	TApp extends ColumnStorageType,
	const TOpts extends ColumnOptions = {}
>(
	name: TName,
	storageType: TApp,
	opts?: TOpts
): ColumnSpec<TName, TApp, OptsNull<TOpts>, OptsDefault<TOpts>, OptsGenerated<TOpts>> {
	return {
		id: opts?.id ?? 0,
		idExplicit: opts?.id !== undefined,
		name,
		storageType,
		applicationType: storageType,
		nullable: (opts?.nullable ?? false) as OptsNull<TOpts>,
		primaryKey: opts?.primaryKey ?? false,
		default: opts?.default as OptsDefault<TOpts>,
		generated: opts?.generated as OptsGenerated<TOpts>,
		enumValues: opts?.enumValues,
		check: opts?.check,
		min: opts?.min,
		max: opts?.max,
		minLength: opts?.minLength,
		maxLength: opts?.maxLength,
		regex: opts?.regex,
		embeddingSource: opts?.embeddingSource,
		encrypted: opts?.encrypted,
		encryptedIndexable: opts?.encryptedIndexable
	};
}

export function int<const TName extends string, const TOpts extends ColumnOptions = {}>(
	name: TName,
	opts?: TOpts
): ColumnSpec<TName, 'int64', OptsNull<TOpts>, OptsDefault<TOpts>, OptsGenerated<TOpts>> {
	return column(name, 'int64', opts);
}

export function text<const TName extends string, const TOpts extends ColumnOptions = {}>(
	name: TName,
	opts?: TOpts
): ColumnSpec<TName, 'text', OptsNull<TOpts>, OptsDefault<TOpts>, OptsGenerated<TOpts>> {
	return column(name, 'text', opts);
}

export function real<const TName extends string, const TOpts extends ColumnOptions = {}>(
	name: TName,
	opts?: TOpts
): ColumnSpec<TName, 'float64', OptsNull<TOpts>, OptsDefault<TOpts>, OptsGenerated<TOpts>> {
	return column(name, 'float64', opts);
}

export function bool<const TName extends string, const TOpts extends ColumnOptions = {}>(
	name: TName,
	opts?: TOpts
): ColumnSpec<TName, 'bool', OptsNull<TOpts>, OptsDefault<TOpts>, OptsGenerated<TOpts>> {
	return column(name, 'bool', opts);
}

export function json<const TName extends string, const TOpts extends ColumnOptions = {}>(
	name: TName,
	opts?: TOpts
): ColumnSpec<TName, 'json', OptsNull<TOpts>, OptsDefault<TOpts>, OptsGenerated<TOpts>> {
	return column(name, 'json', opts);
}

export function timestamp<const TName extends string, const TOpts extends ColumnOptions = {}>(
	name: TName,
	opts?: TOpts
): ColumnSpec<TName, 'timestamp', OptsNull<TOpts>, OptsDefault<TOpts>, OptsGenerated<TOpts>> {
	return column(name, 'timestamp', opts);
}

export function date<const TName extends string, const TOpts extends ColumnOptions = {}>(
	name: TName,
	opts?: TOpts
): ColumnSpec<TName, 'date', OptsNull<TOpts>, OptsDefault<TOpts>, OptsGenerated<TOpts>> {
	return column(name, 'date', opts);
}

export function blob<const TName extends string, const TOpts extends ColumnOptions = {}>(
	name: TName,
	opts?: TOpts
): ColumnSpec<TName, 'bytes', OptsNull<TOpts>, OptsDefault<TOpts>, OptsGenerated<TOpts>> {
	return column(name, 'bytes', opts);
}

/** Millisecond-precision date (days since epoch × 86400000). */
export function date64<const TName extends string, const TOpts extends ColumnOptions = {}>(
	name: TName,
	opts?: TOpts
): ColumnSpec<TName, 'date64', OptsNull<TOpts>, OptsDefault<TOpts>, OptsGenerated<TOpts>> {
	return column(name, 'date64', opts);
}

/** Nanosecond-precision time-of-day (no date component). */
export function time64<const TName extends string, const TOpts extends ColumnOptions = {}>(
	name: TName,
	opts?: TOpts
): ColumnSpec<TName, 'time64', OptsNull<TOpts>, OptsDefault<TOpts>, OptsGenerated<TOpts>> {
	return column(name, 'time64', opts);
}

/** SQL INTERVAL (months + days + nanoseconds). */
export function intervalCol<const TName extends string, const TOpts extends ColumnOptions = {}>(
	name: TName,
	opts?: TOpts
): ColumnSpec<TName, 'interval', OptsNull<TOpts>, OptsDefault<TOpts>, OptsGenerated<TOpts>> {
	return column(name, 'interval', opts);
}

/** Fixed-point decimal (i128 unscaled value, precision, scale). */
export function decimal128<const TName extends string, const TOpts extends ColumnOptions = {}>(
	name: TName,
	opts?: TOpts
): ColumnSpec<TName, 'decimal128', OptsNull<TOpts>, OptsDefault<TOpts>, OptsGenerated<TOpts>> {
	return column(name, 'decimal128', opts);
}

/** RFC 4122 UUID (16 bytes, big-endian for sort order). */
export function uuid<const TName extends string, const TOpts extends ColumnOptions = {}>(
	name: TName,
	opts?: TOpts
): ColumnSpec<TName, 'uuid', OptsNull<TOpts>, OptsDefault<TOpts>, OptsGenerated<TOpts>> {
	return column(name, 'uuid', opts);
}

/** Native JSON value (parsed, validated, typed as JSON at the storage level). */
export function jsonNative<const TName extends string, const TOpts extends ColumnOptions = {}>(
	name: TName,
	opts?: TOpts
): ColumnSpec<TName, 'json_native', OptsNull<TOpts>, OptsDefault<TOpts>, OptsGenerated<TOpts>> {
	return column(name, 'json_native', opts);
}

/** Variable-length array of homogeneous values (e.g. int[], text[]). */
export function arrayCol<const TName extends string, const TOpts extends ColumnOptions = {}>(
	name: TName,
	opts?: TOpts
): ColumnSpec<TName, 'array', OptsNull<TOpts>, OptsDefault<TOpts>, OptsGenerated<TOpts>> {
	return column(name, 'array', opts);
}

/** A dense float-vector column of dimension `dim` for ANN (`annSearch`).
 *
 * Optional `embeddingSource` records how vectors are produced.
 * Default / omit = application-supplied. `generated_column_spec` materializes
 * transactionally when the runtime has the named provider.
 */
export function embedding<const TName extends string, const TOpts extends ColumnOptions = {}>(
	name: TName,
	dim: number,
	opts?: TOpts
): ColumnSpec<TName, 'embedding', OptsNull<TOpts>, OptsDefault<TOpts>, OptsGenerated<TOpts>> {
	const col = column(name, 'embedding', opts);
	col.embeddingDim = dim;
	if (opts?.embeddingSource !== undefined) {
		col.embeddingSource = opts.embeddingSource;
	}
	return col;
}

/** Serialize kit `EmbeddingSource` to the snake_case JSON shape used by kit-core. */
export function embeddingSourceToJson(source: EmbeddingSource): Record<string, unknown> {
	switch (source.kind) {
		case 'supplied_by_application':
			return { kind: 'supplied_by_application' };
		case 'local_model':
			return {
				kind: 'local_model',
				model_path: source.modelPath,
				model_id: source.modelId
			};
		case 'configured_model':
			return {
				kind: 'configured_model',
				provider_id: source.providerId,
				model_id: source.modelId,
				model_version: source.modelVersion
			};
		case 'generated_column':
			return { kind: 'generated_column', provider: source.provider };
		case 'generated_column_spec':
			return {
				kind: 'generated_column_spec',
				spec: {
					provider_id: source.spec.providerId,
					model_id: source.spec.modelId,
					model_version: source.spec.modelVersion,
					source_columns: source.spec.sourceColumns,
					input_template: source.spec.inputTemplate,
					dimension: source.spec.dimension,
					normalization: source.spec.normalization,
					failure_policy: source.spec.failurePolicy
				}
			};
	}
}

/** A learned-sparse (SPLADE) token-vector column for `sparseMatch`. */
export function sparse<const TName extends string, const TOpts extends ColumnOptions = {}>(
	name: TName,
	opts?: TOpts
): ColumnSpec<TName, 'sparse', OptsNull<TOpts>, OptsDefault<TOpts>, OptsGenerated<TOpts>> {
	return column(name, 'sparse', opts);
}

export interface IndexOptions {
	name?: string;
	unique?: boolean;
	/** Create an FM substring index so `contains()` pushes down to the engine. */
	fm?: boolean;
	/** Create an ANN index on an embedding column for `annSearch()`. */
	ann?: boolean;
	/** ANN representation. `dense` preserves f32 vectors and ranks by cosine
	 * distance. `product` selects product quantization (requires
	 * `annPqNumSubvectors`). */
	annQuantization?: 'binary_sign' | 'dense' | 'product';
	/** ANN graph/structure algorithm. Defaults to `hnsw`. Orthogonal to
	 * `annQuantization`. */
	annAlgorithm?: 'hnsw' | 'diskann' | 'ivf';
	/** Optional SQL predicate for a partial index. */
	predicate?: string;
	/** HNSW graph degree. */
	annM?: number;
	/** HNSW construction search width. */
	annEfConstruction?: number;
	/** HNSW query search width. */
	annEfSearch?: number;
	/** DiskANN max graph degree R. */
	annDiskannR?: number;
	/** DiskANN build search-list size L. */
	annDiskannL?: number;
	/** DiskANN query beam width. */
	annDiskannBeamWidth?: number;
	/** DiskANN robust-prune alpha × 100 (120 = 1.2). */
	annDiskannAlpha?: number;
	/** IVF inverted-list (centroid) count. */
	annIvfNlist?: number;
	/** IVF probe count at query time. */
	annIvfNprobe?: number;
	/** IVF k-means training sample cap. */
	annIvfTrainingSamples?: number;
	/** Product-quantizer training sample cap. */
	annPqTrainingSamples?: number;
	/** Product-quantizer deterministic training seed. */
	annPqSeed?: number | bigint;
	/** Product-quantizer exact-rerank factor (0 disables). */
	annPqRerankFactor?: number;
	/** Product-quantization sub-vector count (required when
	 * `annQuantization: 'product'`). */
	annPqNumSubvectors?: number;
	/** Product-quantization codebook bit width (default 8). */
	annPqBits?: number;
	/** Create a sparse (SPLADE) index on a sparse column for `sparseMatch()`. */
	sparse?: boolean;
	/** Create a MinHash/LSH set-similarity index to accelerate `setSimilarity()`. */
	minhash?: boolean;
	minhashPermutations?: number;
	minhashBands?: number;
	/** Create a learned-range (PGM zonemap) index to accelerate range predicates
	 * (`gt`/`gte`/`lt`/`lte`) on numeric/timestamp columns. */
	learnedRange?: boolean;
	learnedRangeEpsilon?: number;
	/** Create an in-engine BM25 index on a text/bytes column. */
	bm25?: boolean;
	bm25K1?: number;
	bm25B?: number;
	bm25Lowercase?: boolean;
	bm25Stopwords?: boolean;
	bm25Stemming?: boolean;
}

export interface UniqueOptions {
	name?: string;
}

export interface ForeignKeyOptions {
	name?: string;
	onDelete?: ForeignKeySpec['onDelete'];
}

export interface ForeignKeyReference {
	table: string;
	columns: string[];
}

export function index(columns: string[], opts: IndexOptions = {}): IndexSpec {
	if (opts.annQuantization !== undefined && !opts.ann) {
		throw new Error('annQuantization requires ann: true');
	}
	if (opts.annAlgorithm !== undefined && !opts.ann) {
		throw new Error('annAlgorithm requires ann: true');
	}
	for (const annTunable of [
		'annM',
		'annEfConstruction',
		'annEfSearch',
		'annDiskannR',
		'annDiskannL',
		'annDiskannBeamWidth',
		'annDiskannAlpha',
		'annIvfNlist',
		'annIvfNprobe',
		'annIvfTrainingSamples',
		'annPqTrainingSamples',
		'annPqSeed',
		'annPqRerankFactor',
		'annPqNumSubvectors',
		'annPqBits'
	] as const) {
		if (opts[annTunable] !== undefined && !opts.ann) {
			throw new Error(`${annTunable} requires ann: true`);
		}
	}
	if (opts.annQuantization === 'product' && opts.annPqNumSubvectors === undefined) {
		throw new Error("annQuantization: 'product' requires annPqNumSubvectors");
	}
	const kindFlags = [
		opts.fm ? 'fm' : null,
		opts.ann ? 'ann' : null,
		opts.sparse ? 'sparse' : null,
		opts.minhash ? 'minhash' : null,
		opts.learnedRange ? 'learned_range' : null,
		opts.bm25 ? 'bm25' : null
	].filter((flag): flag is string => flag !== null);
	if (kindFlags.length > 1) {
		throw new Error(`index declares conflicting kinds: ${kindFlags.join(', ')}`);
	}
	for (const bm25Opt of ['bm25K1', 'bm25B', 'bm25Lowercase', 'bm25Stopwords', 'bm25Stemming'] as const) {
		if (opts[bm25Opt] !== undefined && !opts.bm25) {
			throw new Error(`${bm25Opt} requires bm25: true`);
		}
	}
	return {
		name: opts.name ?? `idx_${columns.join('_')}`,
		columns,
		unique: opts.unique ?? false,
		kind: opts.fm
			? 'fm'
			: opts.ann
				? 'ann'
				: opts.sparse
					? 'sparse'
					: opts.minhash
						? 'minhash'
						: opts.learnedRange
							? 'learned_range'
							: opts.bm25
								? 'bm25'
								: 'bitmap',
		annQuantization: opts.ann ? (opts.annQuantization ?? 'binary_sign') : undefined,
		annAlgorithm: opts.ann ? opts.annAlgorithm : undefined,
		predicate: opts.predicate,
		annM: opts.annM,
		annEfConstruction: opts.annEfConstruction,
		annEfSearch: opts.annEfSearch,
		annDiskannR: opts.annDiskannR,
		annDiskannL: opts.annDiskannL,
		annDiskannBeamWidth: opts.annDiskannBeamWidth,
		annDiskannAlpha: opts.annDiskannAlpha,
		annIvfNlist: opts.annIvfNlist,
		annIvfNprobe: opts.annIvfNprobe,
		annIvfTrainingSamples: opts.annIvfTrainingSamples,
		annPqTrainingSamples: opts.annPqTrainingSamples,
		annPqSeed: opts.annPqSeed,
		annPqRerankFactor: opts.annPqRerankFactor,
		annPqNumSubvectors: opts.annPqNumSubvectors,
		annPqBits: opts.annPqBits,
		minhashPermutations: opts.minhashPermutations,
		minhashBands: opts.minhashBands,
		learnedRangeEpsilon: opts.learnedRangeEpsilon,
		bm25K1: opts.bm25K1,
		bm25B: opts.bm25B,
		bm25Lowercase: opts.bm25Lowercase,
		bm25Stopwords: opts.bm25Stopwords,
		bm25Stemming: opts.bm25Stemming
	};
}

export function unique(columns: string[], opts: UniqueOptions = {}): UniqueSpec {
	return {
		name: opts.name ?? `uq_${columns.join('_')}`,
		columns
	};
}

export function foreignKey(
	columns: string[],
	references: ForeignKeyReference,
	opts: ForeignKeyOptions = {}
): ForeignKeySpec {
	return {
		name: opts.name ?? `fk_${columns.join('_')}_${references.table}`,
		columns,
		referencesTable: references.table,
		referencesColumns: references.columns,
		onDelete: opts.onDelete ?? 'restrict'
	};
}

export function check(name: string, expr: CheckSpec['expr']): CheckSpec {
	return { name, expr };
}

export interface TableOptions<TColumns extends readonly ColumnSpec[]> {
	id?: number;
	columns: TColumns;
	primaryKey: string | string[];
	indexes?: IndexSpec[];
	foreignKeys?: ForeignKeySpec[];
	unique?: UniqueSpec[];
	checks?: CheckSpec[];
}

type ColumnMap<TColumns extends readonly ColumnSpec[]> = {
	[K in TColumns[number] as K['name'] extends keyof TableSpec<TColumns>
		? never
		: K['name']]: K;
};

let nextTableId = 1;

export function table<const TColumns extends readonly ColumnSpec[]>(
	name: string,
	options: TableOptions<TColumns>
): TableSpec<TColumns> & ColumnMap<TColumns> {
	const columns = options.columns;
	assignColumnIds(name, columns);

	const primaryKey = Array.isArray(options.primaryKey)
		? options.primaryKey
		: [options.primaryKey];
	const indexes = options.indexes ?? [];
	const foreignKeys = options.foreignKeys ?? [];
	const unique = [...(options.unique ?? [])];
	const checks = options.checks ?? [];

	// A unique index also enforces uniqueness (guard-backed), matching SQL where
	// a UNIQUE index is a UNIQUE constraint. Synthesize a constraint for each
	// unique index unless one already covers the same columns.
	const sameCols = (a: string[], b: string[]) =>
		a.length === b.length && a.every((c, i) => c === b[i]);
	for (const idx of indexes) {
		if (idx.unique && !unique.some((u) => sameCols(u.columns, idx.columns))) {
			unique.push({ name: idx.name, columns: idx.columns });
		}
	}

	const columnNames = new Set<string>();
	const columnIds = new Set<number>();
	for (const col of columns) {
		if (columnNames.has(col.name)) {
			throw new Error(`Duplicate column name "${col.name}" in table "${name}"`);
		}
		columnNames.add(col.name);
		if (columnIds.has(col.id)) {
			throw new Error(`Duplicate column id ${col.id} in table "${name}"`);
		}
		columnIds.add(col.id);
	}

	for (const pk of primaryKey) {
		if (!columnNames.has(pk)) {
			throw new Error(`Primary key column "${pk}" not found in table "${name}"`);
		}
	}

	for (const idx of indexes) {
		for (const c of idx.columns) {
			if (!columnNames.has(c)) {
				throw new Error(`Index column "${c}" not found in table "${name}"`);
			}
		}
	}

	for (const u of unique) {
		for (const c of u.columns) {
			if (!columnNames.has(c)) {
				throw new Error(`Unique column "${c}" not found in table "${name}"`);
			}
		}
	}

	for (const fk of foreignKeys) {
		for (const c of fk.columns) {
			if (!columnNames.has(c)) {
				throw new Error(`Foreign key column "${c}" not found in table "${name}"`);
			}
		}
	}

	const spec: Record<string, unknown> = {
		tableId: options.id ?? nextTableId++,
		name,
		columns,
		primaryKey,
		indexes,
		foreignKeys,
		unique,
		checks,
		// Reliable accessor for any column, including one whose name shadows a
		// table property (e.g. a column named `name`) and therefore has no direct
		// `table.<column>` accessor.
		column(columnName: string): ColumnSpec {
			const col = columns.find((c) => c.name === columnName);
			if (!col) {
				throw new Error(`Column "${columnName}" not found in table "${name}"`);
			}
			return col;
		}
	};
	for (const col of columns) {
		if (!(col.name in spec)) {
			spec[col.name] = col;
		}
	}
	return spec as TableSpec<TColumns> & ColumnMap<TColumns>;
}

function assignColumnIds(name: string, columns: readonly ColumnSpec[]): void {
	const used = new Set<number>();
	for (const col of columns) {
		if (col.idExplicit && (!Number.isInteger(col.id) || col.id <= 0 || col.id > 65535)) {
			throw new Error(`Column "${col.name}" in table "${name}" has invalid id ${col.id}`);
		}
		if (col.id <= 0) continue;
		if (columnIdTaken(used, col.id)) {
			throw new Error(`Duplicate column id ${col.id} in table "${name}"`);
		}
	}

	let nextId = 1;
	for (const col of columns) {
		if (col.id > 0) continue;
		while (used.has(nextId)) nextId++;
		col.id = nextId++;
		used.add(col.id);
	}
}

function columnIdTaken(used: Set<number>, id: number): boolean {
	if (used.has(id)) return true;
	used.add(id);
	return false;
}

export class Schema {
	private readonly byName = new Map<string, TableSpec>();
	private readonly byId = new Map<number, TableSpec>();

	constructor(tables: TableSpec[]) {
		for (const t of tables) {
			if (this.byName.has(t.name)) {
				throw new Error(`Duplicate table name "${t.name}"`);
			}
			if (this.byId.has(t.tableId)) {
				throw new Error(`Duplicate table id ${t.tableId}`);
			}
			this.byName.set(t.name, t);
			this.byId.set(t.tableId, t);
		}
	}

	tablesList(): TableSpec[] {
		return Array.from(this.byName.values());
	}

	table(name: string): TableSpec {
		const t = this.byName.get(name);
		if (!t) {
			throw new Error(`Table "${name}" not found in schema`);
		}
		return t;
	}

	hasTable(name: string): boolean {
		return this.byName.has(name);
	}
}
