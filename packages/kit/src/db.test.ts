import { describe, it, expect } from 'vitest';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { KitDatabase } from './db.js';
import { addIndex } from './migrate.js';
import { encodeUniqueKey, KIT_KEY_VERSION } from './keys.js';
import { Schema, table, int, text, bool, real, json, embedding, index } from './schema.js';
import { eq, gt, gte } from './query.js';
import { procedure } from './procedure.js';
import { newColumn, textValue, trigger } from './trigger.js';
import { nowDefault, staticDefault } from './defaults.js';

function makeTempDir(): string {
	return mkdtempSync(join(tmpdir(), 'kit-db-test-'));
}

describe('KitDatabase', () => {
	it('creates a BM25 index and ranks text queries through Kit search', () => {
		const docs = table('docs', {
			columns: [int('id', { primaryKey: true }), text('body')],
			primaryKey: 'id',
			indexes: [index(['body'], { name: 'idx_docs_body', bm25: true })]
		});
		const dir = makeTempDir();
		const db = KitDatabase.openSync(dir, new Schema([docs]));
		try {
			db.insertInto(docs).values({ id: 1n, body: 'portfolio losses after earnings report' }).executeSync();
			db.insertInto(docs).values({ id: 2n, body: 'sunny weather and travel plans' }).executeSync();
			db.insertInto(docs).values({ id: 3n, body: 'earnings losses hit the portfolio hard' }).executeSync();
			const hits = db.search('docs', {
				retrievers: [{ kind: 'bm25', column: 'body', k: 2, query: 'portfolio loss' }],
				limit: 2
			});
			expect(hits).toHaveLength(2);
			const ids = hits.map((hit) => Number(hit.cells.cells.find((cell) => cell.columnId === 1)?.int64));
			expect(ids.includes(1) || ids.includes(3)).toBe(true);
			expect(ids.includes(2)).toBe(false);
			expect(hits[0]?.components[0]?.rawScoreKind).toBe('bm25');
		} finally {
			db.close();
			rmSync(dir, { recursive: true, force: true });
		}
	});

	it('creates a declared BM25 index when reopening an existing table', () => {
		const bare = table('docs', {
			columns: [int('id', { primaryKey: true }), text('body')],
			primaryKey: 'id'
		});
		const indexed = table('docs', {
			columns: [int('id', { primaryKey: true }), text('body')],
			primaryKey: 'id',
			indexes: [index(['body'], { name: 'idx_docs_body', bm25: true, bm25K1: 1.5, bm25B: 0.5 })]
		});
		const dir = makeTempDir();
		const first = KitDatabase.openSync(dir, new Schema([bare]));
		first.insertInto(bare).values({ id: 1n, body: 'portfolio losses after earnings report' }).executeSync();
		first.insertInto(bare).values({ id: 2n, body: 'sunny weather and travel plans' }).executeSync();
		first.close();
		const db = KitDatabase.openSync(dir, new Schema([indexed]));
		try {
			const hits = db.search('docs', {
				retrievers: [{ kind: 'bm25', column: 'body', k: 2, query: 'portfolio' }],
				limit: 2
			});
			expect(hits.length).toBeGreaterThan(0);
			expect(hits[0]?.components[0]?.rawScoreKind).toBe('bm25');
			expect(db.schema.table('docs').indexes[0]).toMatchObject({
				kind: 'bm25',
				bm25K1: 1.5,
				bm25B: 0.5
			});
		} finally {
			db.close();
			rmSync(dir, { recursive: true, force: true });
		}
	});

	it('rejects incompatible existing physical index when reopening with BM25 declaration', () => {
		const bitmapSchema = table('docs', {
			columns: [int('id', { primaryKey: true }), text('body')],
			primaryKey: 'id',
			indexes: [index(['body'], { name: 'idx_docs_body' })]
		});
		const bm25Schema = table('docs', {
			columns: [int('id', { primaryKey: true }), text('body')],
			primaryKey: 'id',
			indexes: [index(['body'], { name: 'idx_docs_body', bm25: true })]
		});
		const dir = makeTempDir();
		const first = KitDatabase.openSync(dir, new Schema([bitmapSchema]));
		first.close();
		try {
			expect(() => KitDatabase.openSync(dir, new Schema([bm25Schema]))).toThrow(/incompatible/i);
		} finally {
			rmSync(dir, { recursive: true, force: true });
		}
	});

	it('rejects changed BM25 options on an existing physical index', () => {
		const v1 = table('docs', {
			columns: [int('id', { primaryKey: true }), text('body')],
			primaryKey: 'id',
			indexes: [index(['body'], { name: 'idx_docs_body', bm25: true, bm25K1: 1.2, bm25Lowercase: true })]
		});
		const v2 = table('docs', {
			columns: [int('id', { primaryKey: true }), text('body')],
			primaryKey: 'id',
			indexes: [index(['body'], { name: 'idx_docs_body', bm25: true, bm25K1: 1.8, bm25Lowercase: false })]
		});
		const dir = makeTempDir();
		const first = KitDatabase.openSync(dir, new Schema([v1]));
		first.close();
		try {
			expect(() => KitDatabase.openSync(dir, new Schema([v2]))).toThrow(/incompatible/i);
		} finally {
			rmSync(dir, { recursive: true, force: true });
		}
	});

	it('creates multi-column and unique BM25 declarations when reopening an existing table', () => {
		const bare = table('docs', {
			columns: [int('id', { primaryKey: true }), text('title'), text('body'), text('slug')],
			primaryKey: 'id'
		});
		const indexed = table('docs', {
			columns: [int('id', { primaryKey: true }), text('title'), text('body'), text('slug')],
			primaryKey: 'id',
			indexes: [
				index(['title', 'body'], { name: 'idx_docs_text', bm25: true }),
				index(['slug'], { name: 'idx_docs_slug', unique: true, bm25: true })
			]
		});
		const dir = makeTempDir();
		const first = KitDatabase.openSync(dir, new Schema([bare]));
		first
			.insertInto(bare)
			.values({ id: 1n, title: 'portfolio alert', body: 'earnings losses', slug: 'doc-1' })
			.executeSync();
		first.close();
		const db = KitDatabase.openSync(dir, new Schema([indexed]));
		try {
			const titleHits = db.search('docs', {
				retrievers: [{ kind: 'bm25', column: 'title', k: 2, query: 'portfolio' }],
				limit: 2
			});
			const bodyHits = db.search('docs', {
				retrievers: [{ kind: 'bm25', column: 'body', k: 2, query: 'earnings' }],
				limit: 2
			});
			const slugHits = db.search('docs', {
				retrievers: [{ kind: 'bm25', column: 'slug', k: 2, query: 'doc' }],
				limit: 2
			});
			expect(titleHits).toHaveLength(1);
			expect(bodyHits).toHaveLength(1);
			expect(slugHits).toHaveLength(1);
			const textIdx = db.schema.table('docs').indexes.find((i) => i.name === 'idx_docs_text');
			const slugIdx = db.schema.table('docs').indexes.find((i) => i.name === 'idx_docs_slug');
			expect(textIdx?.columns).toEqual(['title', 'body']);
			expect(slugIdx?.unique).toBe(true);
			// Backfilled unique guard rejects a duplicate of the pre-existing row.
			expect(() =>
				db
					.insertInto(indexed)
					.values({ id: 2n, title: 'other', body: 'other', slug: 'doc-1' })
					.executeSync()
			).toThrow(/duplicate|unique/i);
		} finally {
			db.close();
			rmSync(dir, { recursive: true, force: true });
		}
	});

	it('rejects declaring a unique BM25 index on reopen when existing rows already have duplicates', () => {
		const bare = table('docs', {
			columns: [int('id', { primaryKey: true }), text('slug')],
			primaryKey: 'id'
		});
		const uniqueBm25 = table('docs', {
			columns: [int('id', { primaryKey: true }), text('slug')],
			primaryKey: 'id',
			indexes: [index(['slug'], { name: 'idx_docs_slug', unique: true, bm25: true })]
		});
		const dir = makeTempDir();
		const first = KitDatabase.openSync(dir, new Schema([bare]));
		first.insertInto(bare).values({ id: 1n, slug: 'dup-slug' }).executeSync();
		first.insertInto(bare).values({ id: 2n, slug: 'dup-slug' }).executeSync();
		first.close();
		try {
			expect(() => KitDatabase.openSync(dir, new Schema([uniqueBm25]))).toThrow(/duplicate|unique/i);
		} finally {
			rmSync(dir, { recursive: true, force: true });
		}
	});

	it('accepts recovered physical index names without duplicate suffixes and replaces them cleanly', async () => {
		const initial = table('docs', {
			columns: [int('id', { primaryKey: true }), text('body')],
			primaryKey: 'id',
			indexes: [index(['body'], { name: 'idx_body', bm25: true, bm25K1: 1.2 })]
		});
		// Simulate caller passing the recovered physical name `idx_body_body`.
		const recovered = table('docs', {
			columns: [int('id', { primaryKey: true }), text('body')],
			primaryKey: 'id',
			indexes: [index(['body'], { name: 'idx_body_body', bm25: true, bm25K1: 1.2 })]
		});
		const dir = makeTempDir();
		const first = KitDatabase.openSync(dir, new Schema([initial]));
		first.insertInto(initial).values({ id: 1n, body: 'portfolio losses' }).executeSync();
		first.close();

		const db = KitDatabase.openSync(dir, new Schema([recovered]));
		try {
			// In-place replacement keeps physical name `idx_body_body` without double-suffixing.
			const inPlace = index(['body'], { name: 'idx_body_body', bm25: true, bm25K1: 1.4, bm25B: 0.6 });
			const inPlaceJob = db.startReplaceIndex('docs', 'idx_body_body', inPlace);
			expect((await db.waitIndexBuild(inPlaceJob, 60_000)).state).toBe('succeeded');
			expect(db.nativeDb.tableIndexSpecs?.('docs').map((i) => i.name)).toContain('idx_body_body');
			expect(db.nativeDb.tableIndexSpecs?.('docs').map((i) => i.name)).not.toContain('idx_body_body_body');

			const replacement = index(['body'], { name: 'idx_body_v2', bm25: true, bm25K1: 1.7, bm25B: 0.5 });
			const jobId = db.startReplaceIndex('docs', 'idx_body_body', replacement);
			const job = await db.waitIndexBuild(jobId, 60_000);
			expect(job.state).toBe('succeeded');
			expect(db.schema.table('docs').indexes.map((i) => i.name)).toEqual(['idx_body_v2']);
			expect(db.schema.table('docs').indexes[0]?.bm25K1).toBeCloseTo(1.7, 4);
		} finally {
			db.close();
			rmSync(dir, { recursive: true, force: true });
		}
	});

	it('reconciles schema and catalog after online startCreateIndex so startReplaceIndex finds it', async () => {
		const bare = table('docs', {
			columns: [int('id', { primaryKey: true }), text('body')],
			primaryKey: 'id'
		});
		const dir = makeTempDir();
		const db = KitDatabase.openSync(dir, new Schema([bare]));
		try {
			const latestCatalogIndexes = () => {
				const rows = db.nativeDb.table('__kit_schema_catalog').query([]);
				const last = rows[rows.length - 1]!;
				const json = last.cells.find((c) => c.columnId === 2)?.text ?? '[]';
				const parsed = JSON.parse(json) as Array<{ name: string; indexes: Array<{ name: string; bm25K1?: number }> }>;
				return parsed.find((t) => t.name === 'docs')?.indexes ?? [];
			};

			db.insertInto(bare).values({ id: 1n, body: 'portfolio losses after earnings' }).executeSync();
			const createJob = db.startCreateIndex(
				'docs',
				index(['body'], { name: 'idx_online_bm25', bm25: true, bm25K1: 1.3 })
			);
			const created = await db.waitIndexBuild(createJob, 60_000);
			expect(created.state).toBe('succeeded');
			expect(db.schema.table('docs').indexes.map((i) => i.name)).toEqual(['idx_online_bm25']);
			expect(latestCatalogIndexes().map((i) => i.name)).toEqual(['idx_online_bm25']);

			const replaceJob = db.startReplaceIndex(
				'docs',
				'idx_online_bm25',
				index(['body'], { name: 'idx_online_bm25_v2', bm25: true, bm25K1: 1.8 })
			);
			const replaced = await db.waitIndexBuild(replaceJob, 60_000);
			expect(replaced.state).toBe('succeeded');
			expect(db.schema.table('docs').indexes.map((i) => i.name)).toEqual(['idx_online_bm25_v2']);
			expect(db.schema.table('docs').indexes[0]?.bm25K1).toBeCloseTo(1.8, 4);
			expect(latestCatalogIndexes().map((i) => i.name)).toEqual(['idx_online_bm25_v2']);
			expect(latestCatalogIndexes()[0]?.bm25K1).toBeCloseTo(1.8, 4);
		} finally {
			db.close();
			rmSync(dir, { recursive: true, force: true });
		}
	});

	it('fails closed immediately without calling startCreateIndex or writing catalog when native tableIndexSpecs is absent', () => {
		const docs = table('docs', {
			columns: [int('id', { primaryKey: true }), text('body')],
			primaryKey: 'id',
			indexes: [index(['body'], { name: 'idx_docs_body', bm25: true })]
		});
		const events: string[] = [];
		const mockDb = {
			tableNames: () => ['__kit_schema_catalog', '__kit_migrations', '__kit_unique_keys', '__kit_row_guards', '__kit_sequences', 'docs'],
			tableColumnSpecs: (name: string) =>
				name === 'docs'
					? [
							{ id: 1, name: 'id', ty: 1, primaryKey: true, nullable: false },
							{ id: 2, name: 'body', ty: 3, primaryKey: false, nullable: false }
						]
					: [],
			createTable: () => {},
			startCreateIndex: () => {
				events.push('startCreateIndex');
				return 1n;
			},
			indexJob: () => ({ jobId: 1n, state: 'succeeded', progress: 1, done: 1n, total: 1n }),
			table: (name: string) => ({
				query: () => [],
				put: () => {
					events.push(`put:${name}`);
					return { rowId: 1n };
				},
				commit: () => {
					events.push(`commit:${name}`);
					return 1n;
				}
			})
		};
		const initialize = (KitDatabase as unknown as { initialize: (db: unknown, schema: Schema) => KitDatabase }).initialize;
		expect(() => initialize(mockDb, new Schema([docs]))).toThrow(/tableIndexSpecs/i);
		expect(events).toEqual([]);
	});

	it('preserves existing unique guards for RLS-hidden rows and rejects duplicates against them', () => {
		const docs = table('docs', {
			columns: [int('id', { primaryKey: true }), text('slug')],
			primaryKey: 'id',
			indexes: [index(['slug'], { name: 'idx_slug', unique: true, bm25: true })]
		});
		const makeMock = (visibleSlug: string) => {
			const deleted: bigint[] = [];
			const inserted: string[] = [];
			// Existing guard for RLS-hidden row id=2 with slug='hidden-slug'
			const hiddenGuard = {
				rowId: 99n,
				cells: [
					{ columnId: 1, text: encodeUniqueKey(KIT_KEY_VERSION, 'idx_slug', ['hidden-slug']) },
					{ columnId: 2, text: 'idx_slug' },
					{ columnId: 3, text: 'docs' },
					{ columnId: 4, text: 'i:2' },
					{ columnId: 5, text: '2026-01-01T00:00:00.000Z' }
				]
			};
			const mockDb = {
				tableNames: () => [
					'__kit_schema_catalog',
					'__kit_migrations',
					'__kit_unique_keys',
					'__kit_row_guards',
					'__kit_sequences',
					'docs'
				],
				tableColumnSpecs: (name: string) =>
					name === 'docs'
						? [
								{ id: 1, name: 'id', ty: 1, primaryKey: true, nullable: false },
								{ id: 2, name: 'slug', ty: 3, primaryKey: false, nullable: false }
							]
						: [],
				tableIndexSpecs: () => [{ name: 'idx_slug_slug', columnId: 2, kind: 6 }],
				createTable: () => {},
				begin: () => ({
					put: (_tbl: string, cells: Array<{ columnId: number; text?: string }>) => {
						const key = cells.find((c) => c.columnId === 1)?.text;
						if (key) inserted.push(key);
					},
					delete: (_tbl: string, rowId: bigint) => deleted.push(rowId),
					commit: () => 1n,
					rollback: () => {}
				}),
				table: (name: string) => ({
					query: () =>
						name === 'docs'
							? [
									{
										rowId: 1n,
										cells: [
											{ columnId: 1, int64: 1n },
											{ columnId: 2, text: visibleSlug }
										]
									}
								]
							: name === '__kit_unique_keys'
								? [hiddenGuard]
								: [],
					put: () => ({ rowId: 1n }),
					commit: () => 1n
				})
			};
			return { mockDb, deleted, inserted };
		};

		const initialize = (KitDatabase as unknown as { initialize: (db: unknown, schema: Schema) => KitDatabase }).initialize;
		// Visible row has distinct slug: hidden row's guard (rowId 99n) must NOT be deleted!
		const ok = makeMock('visible-slug');
		initialize(ok.mockDb, new Schema([docs]));
		expect(ok.deleted).toEqual([]);
		expect(ok.inserted).toHaveLength(1);

		// Visible row collides with hidden row's guard: must fail closed with KitDuplicateError!
		const dup = makeMock('hidden-slug');
		expect(() => initialize(dup.mockDb, new Schema([docs]))).toThrow(/duplicate|unique/i);
		expect(dup.deleted).toEqual([]);
	});

	it('preserves 64-bit PQ default seed across reopen and validates PQ option drift', () => {
		const pqTable = table('vecs', {
			columns: [int('id', { primaryKey: true }), embedding('vec', 4)],
			primaryKey: 'id',
			indexes: [
				index(['vec'], {
					name: 'idx_vec_pq',
					ann: true,
					annQuantization: 'product',
					annPqNumSubvectors: 2
				})
			]
		});
		const dir = makeTempDir();
		const first = KitDatabase.openSync(dir, new Schema([pqTable]));
		first.close();
		try {
			// Default seed 0x9E3779B97F4A7C15 (> MAX_SAFE_INTEGER) must survive reopen cleanly.
			const reopened = KitDatabase.openSync(dir, new Schema([pqTable]));
			expect(reopened.schema.table('vecs').indexes[0]?.annPqSeed).toBe(0x9e3779b97f4a7c15n);
			reopened.close();

			// Non-default rerankFactor mismatch must be rejected even when physical uses default 5.
			const drifted = table('vecs', {
				columns: [int('id', { primaryKey: true }), embedding('vec', 4)],
				primaryKey: 'id',
				indexes: [
					index(['vec'], {
						name: 'idx_vec_pq',
						ann: true,
						annQuantization: 'product',
						annPqNumSubvectors: 2,
						annPqRerankFactor: 9
					})
				]
			});
			expect(() => KitDatabase.openSync(dir, new Schema([drifted]))).toThrow(/incompatible/i);
		} finally {
			rmSync(dir, { recursive: true, force: true });
		}
	});

	it('rejects reusing an existing logical index name in online startCreateIndex or startReplaceIndex', () => {
		const docs = table('docs', {
			columns: [int('id', { primaryKey: true }), text('title'), text('body')],
			primaryKey: 'id',
			indexes: [
				index(['body'], { name: 'ix', unique: true, bm25: true }),
				index(['title'], { name: 'other', bm25: true })
			]
		});
		const dir = makeTempDir();
		const db = KitDatabase.openSync(dir, new Schema([docs]));
		try {
			expect(() =>
				db.startCreateIndex('docs', index(['title'], { name: 'ix', bm25: true }))
			).toThrow(/already exists/i);
			expect(() =>
				db.startReplaceIndex('docs', 'other', index(['title'], { name: 'ix', bm25: true }))
			).toThrow(/already exists/i);
			expect(db.schema.table('docs').indexes.find((i) => i.name === 'ix')).toMatchObject({
				columns: ['body'],
				unique: true
			});
		} finally {
			db.close();
			rmSync(dir, { recursive: true, force: true });
		}
	});

	it('rejects unique indexes in online startCreateIndex and startReplaceIndex', () => {
		const docs = table('docs', {
			columns: [int('id', { primaryKey: true }), text('body'), text('slug')],
			primaryKey: 'id',
			indexes: [index(['slug'], { name: 'idx_slug', unique: true, bm25: true })]
		});
		const dir = makeTempDir();
		const db = KitDatabase.openSync(dir, new Schema([docs]));
		try {
			expect(() =>
				db.startCreateIndex('docs', index(['body'], { name: 'idx_body_u', unique: true, bm25: true }))
			).toThrow(/unique/i);
			expect(() =>
				db.startReplaceIndex('docs', 'idx_slug', index(['slug'], { name: 'idx_slug_v2', bm25: true }))
			).toThrow(/unique/i);
		} finally {
			db.close();
			rmSync(dir, { recursive: true, force: true });
		}
	});

	it('does not commit unique guards if physical index build fails on reopen', () => {
		const docs = table('docs', {
			columns: [int('id', { primaryKey: true }), text('slug')],
			primaryKey: 'id',
			indexes: [index(['slug'], { name: 'idx_slug', unique: true, bm25: true })]
		});
		const events: string[] = [];
		const mockDb = {
			tableNames: () => [
				'__kit_schema_catalog',
				'__kit_migrations',
				'__kit_unique_keys',
				'__kit_row_guards',
				'__kit_sequences',
				'docs'
			],
			tableColumnSpecs: (name: string) =>
				name === 'docs'
					? [
							{ id: 1, name: 'id', ty: 1, primaryKey: true, nullable: false },
							{ id: 2, name: 'slug', ty: 3, primaryKey: false, nullable: false }
						]
					: [],
			tableIndexSpecs: () => [],
			createTable: () => {},
			startCreateIndex: () => {
				events.push('start_index');
				return 1n;
			},
			indexJob: () => ({
				jobId: 1n,
				state: 'failed',
				progress: 0,
				done: 0n,
				total: 0n,
				error: 'simulated build failure'
			}),
			begin: () => ({
				put: (tbl: string) => events.push(`txn_put:${tbl}`),
				delete: (tbl: string) => events.push(`txn_delete:${tbl}`),
				commit: () => {
					events.push('txn_commit');
					return 1n;
				},
				rollback: () => {}
			}),
			table: (name: string) => ({
				query: () =>
					name === 'docs'
						? [
								{
									rowId: 1n,
									cells: [
										{ columnId: 1, int64: 1n },
										{ columnId: 2, text: 'slug-1' }
									]
								}
							]
						: [],
				put: () => {
					events.push(`put:${name}`);
					return { rowId: 1n };
				},
				commit: () => {
					events.push(`commit:${name}`);
					return 1n;
				}
			})
		};
		const initialize = (KitDatabase as unknown as { initialize: (db: unknown, schema: Schema) => KitDatabase }).initialize;
		expect(() => initialize(mockDb, new Schema([docs]))).toThrow(/simulated build failure/i);
		expect(events).toEqual(['start_index']);
	});

	it('keeps online job retryable when schema catalog persistence fails', async () => {
		const bare = table('docs', {
			columns: [int('id', { primaryKey: true }), text('body')],
			primaryKey: 'id'
		});
		let failCatalogCommit = false;
		let catalogWrites = 0;
		const physical: Array<{ name: string; columnId: number; kind: number; bm25K1?: number }> = [];
		const mockDb = {
			tableNames: () => [
				'__kit_schema_catalog',
				'__kit_migrations',
				'__kit_unique_keys',
				'__kit_row_guards',
				'__kit_sequences',
				'docs'
			],
			tableColumnSpecs: (name: string) =>
				name === 'docs'
					? [
							{ id: 1, name: 'id', ty: 1, primaryKey: true, nullable: false },
							{ id: 2, name: 'body', ty: 3, primaryKey: false, nullable: false }
						]
					: [],
			tableIndexSpecs: () => physical,
			createTable: () => {},
			startCreateIndex: (_table: string, spec: { name: string; columnId: number; kind: number; bm25K1?: number }) => {
				physical.push(spec);
				return 42n;
			},
			indexJob: () => ({ jobId: 42n, state: 'succeeded', progress: 1, done: 1n, total: 1n }),
			waitIndexJob: async () => ({ jobId: 42n, state: 'succeeded', progress: 1, done: 1n, total: 1n }),
			table: (name: string) => ({
				query: () => [],
				put: () => ({ rowId: 1n }),
				commit: () => {
					if (name === '__kit_schema_catalog' && failCatalogCommit) {
						throw new Error('disk full');
					}
					if (name === '__kit_schema_catalog') catalogWrites += 1;
					return 1n;
				}
			})
		};
		const initialize = (KitDatabase as unknown as { initialize: (db: unknown, schema: Schema) => KitDatabase }).initialize;
		const db = initialize(mockDb, new Schema([bare]));
		const writesAfterInit = catalogWrites;

		const jobId = db.startCreateIndex('docs', index(['body'], { name: 'idx_retry', bm25: true, bm25K1: 1.5 }));
		failCatalogCommit = true;
		await expect(db.waitIndexBuild(jobId, 5_000)).rejects.toThrow(/disk full/i);
		expect(db.schema.table('docs').indexes).toEqual([]);
		expect(catalogWrites).toBe(writesAfterInit);

		// Retry once catalog writes succeed: reconciles memory and writes catalog.
		failCatalogCommit = false;
		const rec = db.indexBuild(jobId);
		expect(rec.state).toBe('succeeded');
		expect(db.schema.table('docs').indexes.map((i) => i.name)).toEqual(['idx_retry']);
		expect(catalogWrites).toBe(writesAfterInit + 1);
	});

	it('compares BM25 float options with exact f32 semantics and rejects NaN', () => {
		const dir = makeTempDir();
		const initial = table('docs', {
			columns: [int('id', { primaryKey: true }), text('body')],
			primaryKey: 'id',
			indexes: [index(['body'], { name: 'idx_body', bm25: true, bm25K1: 12345.6789, bm25B: 0.75 })]
		});
		const first = KitDatabase.openSync(dir, new Schema([initial]));
		first.close();

		try {
			// Same large f64 value round-tripping through engine f32 must be accepted.
			const same = KitDatabase.openSync(dir, new Schema([initial]));
			same.close();

			// Distinct f32 value (0.75 vs 0.7500005) must be rejected.
			const tinyDrift = table('docs', {
				columns: [int('id', { primaryKey: true }), text('body')],
				primaryKey: 'id',
				indexes: [index(['body'], { name: 'idx_body', bm25: true, bm25K1: 12345.6789, bm25B: 0.7500005 })]
			});
			expect(() => KitDatabase.openSync(dir, new Schema([tinyDrift]))).toThrow(/incompatible/i);

			// NaN must be rejected.
			const nanDrift = table('docs', {
				columns: [int('id', { primaryKey: true }), text('body')],
				primaryKey: 'id',
				indexes: [index(['body'], { name: 'idx_body', bm25: true, bm25K1: Number.NaN, bm25B: 0.75 })]
			});
			expect(() => KitDatabase.openSync(dir, new Schema([nanDrift]))).toThrow(/incompatible/i);
		} finally {
			rmSync(dir, { recursive: true, force: true });
		}
	});

	it('reopens existing default MinHash and LearnedRange tables without false incompatibility', () => {
		const docs = table('docs', {
			columns: [int('id', { primaryKey: true }), int('score'), text('tags')],
			primaryKey: 'id',
			indexes: [
				index(['score'], { name: 'idx_score', learnedRange: true }),
				index(['tags'], { name: 'idx_tags', minhash: true })
			]
		});
		const dir = makeTempDir();
		const first = KitDatabase.openSync(dir, new Schema([docs]));
		first.insertInto(docs).values({ id: 1n, score: 42n, tags: '["a","b"]' }).executeSync();
		first.close();

		const reopened = KitDatabase.openSync(dir, new Schema([docs]));
		try {
			expect(reopened.schema.table('docs').indexes.map((i) => i.kind).sort()).toEqual([
				'learned_range',
				'minhash'
			]);
		} finally {
			reopened.close();
			rmSync(dir, { recursive: true, force: true });
		}
	});

	it('handles SQL-created multi-column BM25 indexes across reopen and migration rebuild', async () => {
		const bare = table('docs', {
			columns: [int('id', { primaryKey: true }), text('title'), text('body'), text('slug')],
			primaryKey: 'id'
		});
		const withSqlIndex = table('docs', {
			columns: [int('id', { primaryKey: true }), text('title'), text('body'), text('slug')],
			primaryKey: 'id',
			indexes: [index(['title', 'body'], { name: 'ix', bm25: true })]
		});
		const dir = makeTempDir();
		const first = KitDatabase.openSync(dir, new Schema([bare]));
		first
			.insertInto(bare)
			.values({ id: 1n, title: 'portfolio alert', body: 'earnings losses', slug: 's1' })
			.executeSync();
		await first.sql('CREATE INDEX ix ON docs USING bm25 (title, body)');
		first.close();

		const reopened = KitDatabase.openSync(dir, new Schema([withSqlIndex]));
		try {
			expect(reopened.nativeDb.tableIndexSpecs?.('docs').map((i) => i.name)).toEqual(
				expect.arrayContaining(['ix', 'ix_body'])
			);
			expect(reopened.nativeDb.tableIndexSpecs?.('docs').map((i) => i.name)).not.toContain('ix_title');

			// Migration rebuild (unique addIndex triggers rebuildTableSync) preserves physical names `ix` & `ix_body`.
			await addIndex(reopened, 'docs', index(['slug'], { name: 'idx_slug', unique: true }));
			const rebuiltNames = reopened.nativeDb.tableIndexSpecs?.('docs').map((i) => i.name) ?? [];
			expect(rebuiltNames).toEqual(expect.arrayContaining(['ix', 'ix_body', 'idx_slug_slug']));
			expect(rebuiltNames).not.toContain('ix_title');
		} finally {
			reopened.close();
			rmSync(dir, { recursive: true, force: true });
		}
	});

	it('disambiguates multiple unnamed BM25 retrievers in hybrid search', () => {
		const docs = table('docs', {
			columns: [int('id', { primaryKey: true }), text('title'), text('body')],
			primaryKey: 'id',
			indexes: [index(['title', 'body'], { name: 'idx_docs_text', bm25: true })]
		});
		const dir = makeTempDir();
		const db = KitDatabase.openSync(dir, new Schema([docs]));
		try {
			db.insertInto(docs)
				.values({ id: 1n, title: 'portfolio alert', body: 'earnings losses' })
				.executeSync();
			db.insertInto(docs)
				.values({ id: 2n, title: 'weather update', body: 'sunny forecast' })
				.executeSync();
			const hits = db.search('docs', {
				retrievers: [
					{ kind: 'bm25', column: 'title', k: 2, query: 'portfolio' },
					{ kind: 'bm25', column: 'body', k: 2, query: 'earnings' }
				],
				limit: 2
			});
			expect(hits).toHaveLength(1);
			const names = hits[0]!.components.map((c) => c.retrieverName);
			expect(new Set(names).size).toBe(2);
		} finally {
			db.close();
			rmSync(dir, { recursive: true, force: true });
		}
	});

	it('renames idx_body to idx without retaining stale logical name', async () => {
		const initial = table('docs', {
			columns: [int('id', { primaryKey: true }), text('body')],
			primaryKey: 'id',
			indexes: [index(['body'], { name: 'idx_body', bm25: true, bm25K1: 1.2 })]
		});
		const dir = makeTempDir();
		const db = KitDatabase.openSync(dir, new Schema([initial]));
		try {
			db.insertInto(initial).values({ id: 1n, body: 'portfolio losses' }).executeSync();
			const jobId = db.startReplaceIndex(
				'docs',
				'idx_body',
				index(['body'], { name: 'idx', bm25: true, bm25K1: 1.5 })
			);
			const job = await db.waitIndexBuild(jobId, 60_000);
			expect(job.state).toBe('succeeded');
			expect(db.schema.table('docs').indexes.map((i) => i.name)).toEqual(['idx']);
		} finally {
			db.close();
			rmSync(dir, { recursive: true, force: true });
		}
	});

	it('replaces BinarySign ANN with Dense through a durable online job', async () => {
		const binary = index(['embedding'], {
			name: 'idx_vectors_embedding',
			ann: true
		});
		const vectors = table('vectors', {
			columns: [int('id', { primaryKey: true }), embedding('embedding', 2)],
			primaryKey: 'id',
			indexes: [binary]
		});
		const dir = makeTempDir();
		const db = KitDatabase.openSync(dir, new Schema([vectors]));
		try {
			db.insertInto(vectors).values({ id: 1n, embedding: [1, 0] }).executeSync();
			const dense = index(['embedding'], {
				name: binary.name,
				ann: true,
				annQuantization: 'dense'
			});
			const jobId = db.startReplaceIndex('vectors', binary.name, dense);
			const job = await db.waitIndexBuild(jobId, 60_000);
			expect(job.state).toBe('succeeded');
			expect(db.indexBuild(jobId).state).toBe('succeeded');
		} finally {
			db.close();
			rmSync(dir, { recursive: true, force: true });
		}
	});

	it('passes enum and defaults into the native engine schema', () => {
		const users = table('users', {
			columns: [
				int('id', { primaryKey: true }),
				text('role', { enumValues: ['user', 'admin'] }),
				text('label', { default: staticDefault('new') }),
				text('created_at', { default: nowDefault() })
			],
			primaryKey: 'id'
		});
		const dir = makeTempDir();
		const db = KitDatabase.openSync(dir, new Schema([users]));
		try {
			const specs = db.nativeDb.tableColumnSpecs('users');
			expect(specs.find((column) => column.name === 'role')?.enumVariants).toEqual([
				'user',
				'admin'
			]);
			expect(specs.find((column) => column.name === 'created_at')?.defaultExpr).toBe('now');
			const nativeUsers = db.nativeDb.table('users');
			nativeUsers.put([
				{ columnId: 1, int64: 1n },
				{ columnId: 2, text: 'user' }
			]);
			nativeUsers.commit();
			const [row] = db.selectFrom(users).executeSync();
			expect(row).toMatchObject({ id: 1n, role: 'user', label: 'new' });
			expect(row.created_at).toEqual(expect.any(String));
		} finally {
			db.close();
			rmSync(dir, { recursive: true, force: true });
		}
	});

	it('reopens an encrypted enum table and filters by integer equality', () => {
		const users = table('users', {
			columns: [
				int('id', { primaryKey: true }),
				text('role', { enumValues: ['user', 'admin'] })
			],
			primaryKey: 'id'
		});
		const dir = makeTempDir();
		const first = KitDatabase.createEncryptedSync(dir, new Schema([users]), 'secret');
		first.insertInto(users).values({ id: 1n, role: 'admin' }).executeSync();
		first.close();
		const reopened = KitDatabase.openEncryptedSync(dir, new Schema([users]), 'secret');
		try {
			expect(reopened.selectFrom(users).where(eq(users.id, 1n)).executeSync()).toHaveLength(1);
		} finally {
			reopened.close();
			rmSync(dir, { recursive: true, force: true });
		}
	});

	it('static-default matrix is reflected in native column specs and applied on insert', () => {
		const t = table('defaults', {
			columns: [
				int('id', { primaryKey: true }),
				text('s', { default: staticDefault('draft') }),
				int('n', { default: staticDefault(7) }),
				bool('b', { default: staticDefault(true) }),
				text('nil', { nullable: true, default: staticDefault(null) }),
				text('literal_now', { default: staticDefault('now') }),
				text('dynamic_now', { default: nowDefault() })
			],
			primaryKey: 'id'
		});
		const dir = makeTempDir();
		const db = KitDatabase.openSync(dir, new Schema([t]));
		try {
			const specs = db.nativeDb.tableColumnSpecs('defaults');
			const get = (name: string) => specs.find((c) => c.name === name)!;

			expect(get('s').defaultValue?.text).toBe('draft');
			expect(get('n').defaultValue?.int64).toBe(7n);
			expect(get('b').defaultValue?.boolean).toBe(true);

			const nilSpec = get('nil');
			expect(nilSpec.defaultValue).toBeDefined();
			expect(Object.keys(nilSpec.defaultValue!).filter((k) => k !== 'columnId')).toHaveLength(0);

			expect(get('literal_now').defaultValue?.text).toBe('now');
			expect(get('literal_now').defaultExpr).toBeUndefined();
			expect(get('dynamic_now').defaultExpr).toBe('now');
			expect(get('dynamic_now').defaultValue).toBeUndefined();

			const row = db.insertInto(t).values({ id: 1n }).executeSync();
			expect(row.s).toBe('draft');
			expect(row.n).toBe(7n);
			expect(row.b).toBe(true);
			expect(row.nil).toBeNull();
			expect(row.literal_now).toBe('now');
			expect(row.dynamic_now).toEqual(expect.any(String));
		} finally {
			db.close();
			rmSync(dir, { recursive: true, force: true });
		}
	});

	it('open creates temp directory, internal tables exist, app table list is empty', async () => {
		const dir = makeTempDir();
		const db = await KitDatabase.open(dir, new Schema([]));
		try {
			expect(db.tableNames()).toEqual([]);
		} finally {
			db.close();
			rmSync(dir, { recursive: true, force: true });
		}
	});

	it('close does not throw', async () => {
		const dir = makeTempDir();
		const db = await KitDatabase.open(dir, new Schema([]));
		expect(() => db.close()).not.toThrow();
		rmSync(dir, { recursive: true, force: true });
	});

	it('openSync creates temp directory, internal tables exist, app table list is empty', () => {
		const dir = makeTempDir();
		const db = KitDatabase.openSync(dir, new Schema([]));
		try {
			expect(db.tableNames()).toEqual([]);
		} finally {
			db.close();
			rmSync(dir, { recursive: true, force: true });
		}
	});

	it('openSync propagates stable native lock code instead of creating', () => {
		const dir = makeTempDir();
		const db = KitDatabase.openSync(dir, new Schema([]));
		try {
			let failure: unknown;
			try {
				KitDatabase.openSync(dir, new Schema([]));
			} catch (error) {
				failure = error;
			}
			expect(failure).toMatchObject({ code: 'MONGRELDB_DATABASE_LOCKED' });
		} finally {
			db.close();
			rmSync(dir, { recursive: true, force: true });
		}
	});

	it('openSync propagates stable native auth code instead of creating', () => {
		const dir = makeTempDir();
		KitDatabase.createWithCredentialsSync(dir, new Schema([]), 'admin', 'password').close();
		try {
			let failure: unknown;
			try {
				KitDatabase.openSync(dir, new Schema([]));
			} catch (error) {
				failure = error;
			}
			expect(failure).toMatchObject({ code: 'MONGRELDB_AUTH_REQUIRED' });
		} finally {
			rmSync(dir, { recursive: true, force: true });
		}
	});

	it('reconciles existing table column ids by name on open', () => {
		const v1 = table('widgets', {
			columns: [int('id', { primaryKey: true }), text('name'), int('count')],
			primaryKey: 'id'
		});
		const dir = makeTempDir();
		let db = KitDatabase.openSync(dir, new Schema([v1]));
		try {
			db.insertInto(v1).values({ id: 1n, name: 'adapter', count: 3n }).executeSync();
		} finally {
			db.close();
		}

		const reordered = table('widgets', {
			columns: [int('id', { primaryKey: true }), int('count'), text('name')],
			primaryKey: 'id'
		});
		db = KitDatabase.openSync(dir, new Schema([reordered]));
		try {
			expect(reordered.columns.map((c) => [c.name, c.id])).toEqual([
				['id', 1],
				['count', 3],
				['name', 2]
			]);
			expect(db.selectFrom(reordered).executeSync()).toEqual([
				{ id: 1n, count: 3n, name: 'adapter' }
			]);
		} finally {
			db.close();
		}

		const withInsertedCodeColumn = table('widgets', {
			columns: [
				int('id', { primaryKey: true }),
				text('new_field', { nullable: true }),
				text('name'),
				int('count')
			],
			primaryKey: 'id'
		});
		db = KitDatabase.openSync(dir, new Schema([withInsertedCodeColumn]));
		try {
			expect(withInsertedCodeColumn.columns.map((c) => [c.name, c.id])).toEqual([
				['id', 1],
				['new_field', 4],
				['name', 2],
				['count', 3]
			]);
		} finally {
			db.close();
			rmSync(dir, { recursive: true, force: true });
		}
	});

	it('exportTsv/importTsv round-trips rows across a fresh database', () => {
		const t = table('t', {
			columns: [
				int('id', { primaryKey: true }),
				text('name'),
				real('score', { nullable: true }),
				json('tags', { nullable: true })
			],
			primaryKey: 'id'
		});
		const schema = new Schema([t]);

		const tagsJson = JSON.stringify(['x', 'y']);
		const srcDir = makeTempDir();
		const src = KitDatabase.openSync(srcDir, schema);
		src.insertInto(t).values({ id: 1n, name: 'a\tb\nc', score: 1.5, tags: tagsJson }).executeSync();
		src.insertInto(t).values({ id: 2n, name: 'plain', score: null, tags: null }).executeSync();

		const tsv = src.exportTsv('t');
		// Header + 2 data rows; tab/newline inside the string stay escaped.
		expect(tsv.trimEnd().split('\n')).toHaveLength(3);
		expect(tsv).toContain('a\\tb\\nc');

		const dstDir = makeTempDir();
		const dst = KitDatabase.openSync(dstDir, schema);
		try {
			expect(dst.importTsv('t', tsv)).toBe(2);
			const rows = dst.selectFrom(t).executeSync();
			expect(rows).toEqual([
				{ id: 1n, name: 'a\tb\nc', score: 1.5, tags: tagsJson },
				{ id: 2n, name: 'plain', score: null, tags: null }
			]);
		} finally {
			src.close();
			dst.close();
			rmSync(srcDir, { recursive: true, force: true });
			rmSync(dstDir, { recursive: true, force: true });
		}
	});

	it('rowsAtEpoch reads a table as of a past commit epoch', () => {
		const t = table('t', {
			columns: [int('id', { primaryKey: true }), text('name')],
			primaryKey: 'id'
		});
		const dir = makeTempDir();
		const db = KitDatabase.openSync(dir, new Schema([t]));
		try {
			db.setHistoryRetentionEpochs(100);
			expect(db.historyRetentionEpochs()).toBe(100n);
			db.insertInto(t).values({ id: 1n, name: 'orig' }).executeSync();
			const e1 = db.snapshotEpoch();
			db.updateTable(t).set({ name: 'updated' }).where(eq(t.id, 1n)).executeSync();

			const past = db.rowsAtEpoch('t', e1);
			expect(past).toEqual([{ id: 1n, name: 'orig' }]);
			const now = db.rowsAtEpoch('t', db.snapshotEpoch());
			expect(now).toEqual([{ id: 1n, name: 'updated' }]);
			expect(db.earliestRetainedEpoch()).toBeLessThanOrEqual(e1);
		} finally {
			db.close();
			rmSync(dir, { recursive: true, force: true });
		}
	});

	it('approxAggregate estimates a count with a confidence interval', () => {
		const t = table('t', {
			columns: [int('id', { primaryKey: true }), real('val')],
			primaryKey: 'id'
		});
		const dir = makeTempDir();
		const db = KitDatabase.openSync(dir, new Schema([t]));
		try {
			for (let i = 1n; i <= 300n; i++) {
				db.insertInto(t).values({ id: i, val: Number(i) }).executeSync();
			}
			const res = db.approxAggregate('t', 'count');
			expect(res).not.toBeNull();
			expect(res!.n_population).toBe(300);
			expect(Math.abs(res!.point - 300)).toBeLessThan(1e-6);
			expect(res!.ci_low).toBeLessThanOrEqual(res!.point);
			// sum/avg without a column throws.
			expect(() => db.approxAggregate('t', 'avg')).toThrow();
		} finally {
			db.close();
			rmSync(dir, { recursive: true, force: true });
		}
	}, 30_000);

	it('scanBatched streams every row in bounded batches', () => {
		const t = table('t', {
			columns: [int('id', { primaryKey: true })],
			primaryKey: 'id'
		});
		const dir = makeTempDir();
		const db = KitDatabase.openSync(dir, new Schema([t]));
		try {
			for (let i = 1n; i <= 250n; i++) db.insertInto(t).values({ id: i }).executeSync();
			const ids: number[] = [];
			let maxBatch = 0;
			db.scanBatched('t', 100, (rows) => {
				maxBatch = Math.max(maxBatch, rows.length);
				for (const r of rows) ids.push(Number(r.id));
			});
			expect(ids.length).toBe(250);
			expect(maxBatch).toBeLessThanOrEqual(100);
			expect([...ids].sort((a, b) => a - b)).toEqual(
				Array.from({ length: 250 }, (_, i) => i + 1)
			);
		} finally {
			db.close();
			rmSync(dir, { recursive: true, force: true });
		}
	}, 30_000);

	it('reads and batches rows beyond the native 10000-row page', () => {
		const t = table('t', {
			columns: [int('id', { primaryKey: true })],
			primaryKey: 'id'
		});
		const dir = makeTempDir();
		const db = KitDatabase.openSync(dir, new Schema([t]));
		try {
			db.insertInto(t)
				.valuesMany(Array.from({ length: 10_050 }, (_, i) => ({ id: BigInt(i + 1) })))
				.executeSync();
			expect(db.selectFrom(t).limit(25).offset(10_000).executeSync()).toHaveLength(25);
			expect(
				db.selectFrom(t).where(gte(t.id, 1n)).limit(25).offset(10_000).executeSync()
			).toHaveLength(25);
			let count = 0;
			db.scanBatched('t', 4_000, (rows) => {
				count += rows.length;
			});
			expect(count).toBe(10_050);
		} finally {
			db.close();
			rmSync(dir, { recursive: true, force: true });
		}
	}, 30_000);

	it('setSimilarity ranks rows by Jaccard set-similarity', () => {
		const t = table('t', {
			columns: [int('id', { primaryKey: true }), json('tags')],
			primaryKey: 'id'
		});
		const dir = makeTempDir();
		const db = KitDatabase.openSync(dir, new Schema([t]));
		try {
			db.insertInto(t).values({ id: 1n, tags: JSON.stringify(['a', 'b', 'c']) }).executeSync();
			db.insertInto(t).values({ id: 2n, tags: JSON.stringify(['a', 'b', 'x', 'y']) }).executeSync();
			db.insertInto(t).values({ id: 3n, tags: JSON.stringify(['z']) }).executeSync();

			const hits = db.setSimilarity('t', 'tags', ['a', 'b', 'c'], 10);
			expect(hits.map((h) => Number(h.row.id))).toEqual([1, 2]); // row 3 excluded
			expect(hits[0].similarity).toBeCloseTo(1.0, 9);
			expect(hits[1].similarity).toBeCloseTo(0.4, 9); // |{a,b}| / |{a,b,c,x,y}|

			expect(db.setSimilarity('t', 'tags', ['a', 'b', 'c'], 1)).toHaveLength(1);
			expect(() => db.setSimilarity('t', 'missing', ['a'], 1)).toThrow();
		} finally {
			db.close();
			rmSync(dir, { recursive: true, force: true });
		}
	});

	it('stored procedure installs and calls through TypeScript Kit', () => {
		const users = table('users', {
			columns: [int('id', { primaryKey: true }), text('status')],
			primaryKey: 'id'
		});
		const dir = makeTempDir();
		const db = KitDatabase.openSync(dir, new Schema([users]));
		try {
			db.insertInto(users).values({ id: 1n, status: 'active' }).executeSync();
			db.createProcedureSync(
				procedure({
					name: 'read_users',
					mode: 'read_only',
					body: {
						steps: [
							{
								kind: 'native_query',
								id: 'read',
								table: 'users',
								conditions: [],
								projection: [1, 2],
								limit: 10
							}
						],
						return_value: { kind: 'step_rows', value: 'read' }
					}
				})
			);

			const result = db.callProcedureSync('read_users').result as any;
			expect(result.kind).toBe('rows');
			expect(result.value).toHaveLength(1);
			expect(result.value[0].columns['1'].Int64).toBe(1);
		} finally {
			db.close();
			rmSync(dir, { recursive: true, force: true });
		}
	});

	it('trigger installs through TypeScript Kit and fires on Kit writes', () => {
		const users = table('users', {
			columns: [int('id', { primaryKey: true }), text('name')],
			primaryKey: 'id'
		});
		const audit = table('audit', {
			columns: [int('id', { primaryKey: true }), int('user_id'), text('note')],
			primaryKey: 'id'
		});
		const dir = makeTempDir();
		const db = KitDatabase.openSync(dir, new Schema([users, audit]));
		try {
			db.createTriggerSync(
				trigger({
					name: 'users_ai',
					target: { kind: 'table', name: 'users' },
					timing: 'after',
					event: 'insert',
					program: {
						steps: [
							{
								kind: 'insert',
								table: 'audit',
								cells: [
									{ column_id: audit.id.id, value: newColumn(users.id.id) },
									{ column_id: audit.user_id.id, value: newColumn(users.id.id) },
									{ column_id: audit.note.id, value: textValue('created') }
								]
							}
						]
					}
				})
			);

			db.insertInto(users).values({ id: 7n, name: 'ada' }).executeSync();
			expect(db.triggers().map((t) => t.name)).toEqual(['users_ai']);
			expect(db.trigger('users_ai')?.event).toBe('insert');
			expect(db.selectFrom(audit).executeSync()).toEqual([
				{ id: 7n, user_id: 7n, note: 'created' }
			]);
		} finally {
			db.close();
			rmSync(dir, { recursive: true, force: true });
		}
	});

	it('checkpoint keeps committed rows', () => {
		const users = table('users', {
			columns: [int('id', { primaryKey: true }), text('name')],
			primaryKey: 'id'
		});
		const dir = makeTempDir();
		const db = KitDatabase.openSync(dir, new Schema([users]));
		try {
			db.insertInto(users).values({ id: 1n, name: 'ada' }).executeSync();
			db.checkpoint();
			expect(db.selectFrom(users).executeSync()).toEqual([{ id: 1n, name: 'ada' }]);
		} finally {
			db.close();
			rmSync(dir, { recursive: true, force: true });
		}
	});

	it('incrementalAggregate returns exact count/sum/avg, with an optional filter', () => {
		const t = table('t', {
			columns: [int('id', { primaryKey: true }), real('amount')],
			primaryKey: 'id'
		});
		const dir = makeTempDir();
		const db = KitDatabase.openSync(dir, new Schema([t]));
		try {
			for (let i = 1n; i <= 50n; i++) {
				db.insertInto(t).values({ id: i, amount: Number(i) }).executeSync();
			}
			db.flush();
			expect(db.incrementalAggregate('t', 'count').value).toBe(50);
			expect(db.incrementalAggregate('t', 'sum', 'amount').value).toBe(1275); // 1+..+50
			expect(db.incrementalAggregate('t', 'avg', 'amount').value).toBe(25.5);
			// Exact filter: amount >= 46 -> {46..50} (gte on a float has no residual).
			expect(db.incrementalAggregate('t', 'count', undefined, gte(t.amount, 46)).value).toBe(5);
			// An inexact filter (float `>` needs a residual) is rejected.
			expect(() => db.incrementalAggregate('t', 'count', undefined, gt(t.amount, 45))).toThrow();
			// sum without a column throws.
			expect(() => db.incrementalAggregate('t', 'sum')).toThrow();
		} finally {
			db.close();
			rmSync(dir, { recursive: true, force: true });
		}
	});

	it('setSimilarity uses a MinHash index and re-verifies exactly', () => {
		const t = table('t', {
			columns: [int('id', { primaryKey: true }), json('tags')],
			primaryKey: 'id',
			indexes: [index(['tags'], { minhash: true })]
		});
		const dir = makeTempDir();
		const db = KitDatabase.openSync(dir, new Schema([t]));
		try {
			const identical = ['a', 'b', 'c', 'd', 'e', 'f', 'g', 'h'];
			const near = ['a', 'b', 'c', 'd', 'e', 'f', 'g', 'x'];
			const disjoint = ['p', 'q', 'r', 's', 't', 'u', 'v', 'w'];
			db.insertInto(t).values({ id: 1n, tags: JSON.stringify(identical) }).executeSync();
			db.insertInto(t).values({ id: 2n, tags: JSON.stringify(near) }).executeSync();
			db.insertInto(t).values({ id: 3n, tags: JSON.stringify(disjoint) }).executeSync();

			const hits = db.setSimilarity('t', 'tags', identical, 10);
			const ids = hits.map((h) => Number(h.row.id));
			expect(ids).toContain(1); // identical recalled
			expect(ids).toContain(2); // high-Jaccard recalled
			expect(ids).not.toContain(3); // disjoint excluded
			expect(hits[0].row.id).toBe(1n);
			expect(hits[0].similarity).toBeCloseTo(1.0, 9);
		} finally {
			db.close();
			rmSync(dir, { recursive: true, force: true });
		}
	});

	describe('encrypted databases', () => {
		const makeSchema = () => {
			const secrets = table('secrets', {
				columns: [int('id', { primaryKey: true }), text('value')],
				primaryKey: 'id'
			});
			return { schema: new Schema([secrets]), secrets };
		};

		it('createEncryptedSync round-trips rows and reopens with the same passphrase', () => {
			const dir = makeTempDir();
			const { schema, secrets } = makeSchema();
			const db = KitDatabase.createEncryptedSync(dir, schema, 'kit-test-passphrase');
			try {
				db.insertInto(secrets).values({ id: 1n, value: 'hello' }).executeSync();
				db.insertInto(secrets).values({ id: 2n, value: 'world' }).executeSync();
				expect(db.selectFrom(secrets).executeSync().map((r) => r.value)).toEqual([
					'hello',
					'world'
				]);
			} finally {
				db.close();
			}

			const reopened = KitDatabase.openEncryptedSync(dir, schema, 'kit-test-passphrase');
			try {
				const rows = reopened
					.selectFrom(secrets)
					.executeSync()
					.map((r) => ({ id: r.id, value: r.value }));
				expect(rows).toEqual([
					{ id: 1n, value: 'hello' },
					{ id: 2n, value: 'world' }
				]);
			} finally {
				reopened.close();
				rmSync(dir, { recursive: true, force: true });
			}
		});

		it('openEncryptedSync rejects the wrong passphrase', () => {
			const dir = makeTempDir();
			const { schema } = makeSchema();
			const db = KitDatabase.createEncryptedSync(dir, schema, 'correct-passphrase');
			db.close();
			try {
				expect(() =>
					KitDatabase.openEncryptedSync(dir, schema, 'wrong-passphrase')
				).toThrow();
			} finally {
				rmSync(dir, { recursive: true, force: true });
			}
		});

		it('openSync with encryption option creates an encrypted database and reopens it', () => {
			const dir = makeTempDir();
			const { schema, secrets } = makeSchema();
			const db = KitDatabase.openSync(dir, schema, {
				encryption: { passphrase: 'option-passphrase' }
			});
			try {
				db.insertInto(secrets).values({ id: 3n, value: 'option' }).executeSync();
			} finally {
				db.close();
			}

			const reopened = KitDatabase.openEncryptedSync(dir, schema, 'option-passphrase');
			try {
				const row = reopened
					.selectFrom(secrets)
					.where(eq(secrets.id, 3n))
					.executeSync()[0];
				expect(row?.value).toBe('option');
			} finally {
				reopened.close();
				rmSync(dir, { recursive: true, force: true });
			}
		});
	});
});
