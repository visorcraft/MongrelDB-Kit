import { describe, it, expect } from 'vitest';
import {
	table,
	int,
	text,
	timestamp,
	unique,
	index,
	foreignKey,
	check,
	Schema,
	embedding,
	embeddingSourceToJson
} from './schema.js';

describe('schema DSL', () => {
	it('builds a users table spec', () => {
		const users = table('users', {
			columns: [
				int('id', { primaryKey: true }),
				text('email', { nullable: false }),
				text('role', { enumValues: ['user', 'admin'] }),
				timestamp('createdAt', { default: { kind: 'now' } })
			],
			primaryKey: ['id'],
			unique: [unique(['email'])],
			indexes: [index(['email'], { name: 'idx_users_email' })]
		});

		expect(users.name).toBe('users');
		expect(users.primaryKey).toEqual(['id']);
		expect(users.columns.map((c) => c.name)).toEqual(['id', 'email', 'role', 'createdAt']);

		const idCol = users.columns.find((c) => c.name === 'id');
		expect(idCol).toMatchObject({ storageType: 'int64', primaryKey: true, nullable: false });

		const emailCol = users.columns.find((c) => c.name === 'email');
		expect(emailCol).toMatchObject({ storageType: 'text', nullable: false });

		const roleCol = users.columns.find((c) => c.name === 'role');
		expect(roleCol?.enumValues).toEqual(['user', 'admin']);

		const createdAtCol = users.columns.find((c) => c.name === 'createdAt');
		expect(createdAtCol?.default).toEqual({ kind: 'now' });

		expect(users.unique).toHaveLength(1);
		expect(users.unique[0]).toMatchObject({ name: 'uq_email', columns: ['email'] });
	});

	it('declares an in-engine BM25 index', () => {
		const docs = table('docs', {
			columns: [int('id', { primaryKey: true }), text('body')],
			primaryKey: ['id'],
			indexes: [index(['body'], { name: 'idx_docs_body', bm25: true, bm25K1: 1.2, bm25B: 0.75 })]
		});
		expect(docs.indexes[0]).toMatchObject({
			name: 'idx_docs_body',
			kind: 'bm25',
			bm25K1: 1.2,
			bm25B: 0.75
		});
	});

	it('rejects conflicting index kinds and BM25 options without bm25', () => {
		expect(() => index(['body'], { fm: true, bm25: true })).toThrow('conflicting kinds');
		expect(() => index(['body'], { bm25K1: 1.5 })).toThrow('bm25K1 requires bm25: true');
	});

	it('rejects duplicate column names', () => {
		expect(() =>
			table('bad', {
				columns: [int('id'), int('id')],
				primaryKey: ['id']
			})
		).toThrow('Duplicate column name');
	});

	it('honors explicit column ids and assigns auto ids without collisions', () => {
		const users = table('users', {
			columns: [int('id', { id: 10, primaryKey: true }), text('email', { id: 1 }), text('name')],
			primaryKey: ['id']
		});

		expect(users.columns.map((c) => [c.name, c.id])).toEqual([
			['id', 10],
			['email', 1],
			['name', 2]
		]);
	});

	it('rejects invalid explicit column ids', () => {
		expect(() =>
			table('bad', {
				columns: [int('id', { id: 0, primaryKey: true })],
				primaryKey: ['id']
			})
		).toThrow('invalid id');
	});

	it('rejects missing primary key columns', () => {
		expect(() =>
			table('bad', {
				columns: [int('id')],
				primaryKey: ['missing']
			})
		).toThrow('Primary key column');
	});

	it('supports foreign keys and checks', () => {
		const posts = table('posts', {
			columns: [int('id', { primaryKey: true }), int('authorId')],
			primaryKey: ['id'],
			foreignKeys: [
				foreignKey(['authorId'], { table: 'users', columns: ['id'] }, { onDelete: 'cascade' })
			],
			checks: [
				check('positive_id', (row) => typeof row.id === 'number' && row.id > 0)
			]
		});

		expect(posts.foreignKeys[0]).toMatchObject({
			name: 'fk_authorId_users',
			columns: ['authorId'],
			referencesTable: 'users',
			referencesColumns: ['id'],
			onDelete: 'cascade'
		});
		expect(posts.checks[0].name).toBe('positive_id');
	});

	it('Schema holds tables and provides lookup', () => {
		const users = table('users', {
			columns: [int('id', { primaryKey: true })],
			primaryKey: ['id']
		});
		const posts = table('posts', {
			columns: [int('id', { primaryKey: true })],
			primaryKey: ['id']
		});

		const schema = new Schema([users, posts]);
		expect(schema.table('users').name).toBe('users');
		expect(schema.table('posts').name).toBe('posts');
		expect(schema.hasTable('comments')).toBe(false);
		expect(schema.tablesList()).toHaveLength(2);
	});

	it('Schema rejects duplicate table ids', () => {
		const a = table('a', { id: 1, columns: [int('id')], primaryKey: ['id'] });
		const b = table('b', { id: 1, columns: [int('id')], primaryKey: ['id'] });
		expect(() => new Schema([a, b])).toThrow('Duplicate table id');
	});

	it('embedding column accepts embeddingSource metadata for each kind', () => {
		const omitted = embedding('vec', 4);
		expect(omitted.embeddingDim).toBe(4);
		expect(omitted.embeddingSource).toBeUndefined();

		const app = embedding('app_vec', 8, {
			embeddingSource: { kind: 'supplied_by_application' }
		});
		expect(app.embeddingSource).toEqual({ kind: 'supplied_by_application' });

		const local = embedding('local_vec', 4, {
			embeddingSource: {
				kind: 'local_model',
				modelPath: '/models/kit-mini',
				modelId: 'kit-mini'
			}
		});
		expect(local.embeddingSource).toEqual({
			kind: 'local_model',
			modelPath: '/models/kit-mini',
			modelId: 'kit-mini'
		});
		expect(embeddingSourceToJson(local.embeddingSource!)).toEqual({
			kind: 'local_model',
			model_path: '/models/kit-mini',
			model_id: 'kit-mini'
		});

		const gen = embedding('gen_vec', 4, {
			embeddingSource: { kind: 'generated_column', provider: 'my-provider' }
		});
		expect(gen.embeddingSource).toEqual({
			kind: 'generated_column',
			provider: 'my-provider'
		});
		expect(embeddingSourceToJson(gen.embeddingSource!)).toEqual({
			kind: 'generated_column',
			provider: 'my-provider'
		});

		const generatedSpec = embedding('generated_vec', 4, {
			embeddingSource: {
				kind: 'generated_column_spec',
				spec: {
					providerId: 'provider',
					modelId: 'model',
					modelVersion: '1',
					sourceColumns: [1],
					inputTemplate: '{body}',
					dimension: 4,
					normalization: 'none',
					failurePolicy: 'abort_write'
				}
			}
		});
		expect(embeddingSourceToJson(generatedSpec.embeddingSource!)).toEqual({
			kind: 'generated_column_spec',
			spec: {
				provider_id: 'provider',
				model_id: 'model',
				model_version: '1',
				source_columns: [1],
				input_template: '{body}',
				dimension: 4,
				normalization: 'none',
				failure_policy: 'abort_write'
			}
		});

		const docs = table('docs', {
			columns: [int('id', { primaryKey: true }), local],
			primaryKey: ['id'],
			indexes: [index(['local_vec'], { ann: true })]
		});
		const embCol = docs.columns.find((c) => c.name === 'local_vec');
		expect(embCol?.embeddingSource?.kind).toBe('local_model');
		expect(docs.indexes.some((i) => i.kind === 'ann')).toBe(true);
		expect(index(['local_vec'], { ann: true }).annQuantization).toBe('binary_sign');
		expect(
			index(['local_vec'], { ann: true, annQuantization: 'dense' }).annQuantization
		).toBe('dense');
		const tuned = index(['local_vec'], {
			ann: true,
			annQuantization: 'dense',
			annM: 24,
			annEfConstruction: 96,
			annEfSearch: 48,
			predicate: 'local_vec IS NOT NULL'
		});
		expect(tuned).toMatchObject({
			annM: 24,
			annEfConstruction: 96,
			annEfSearch: 48,
			predicate: 'local_vec IS NOT NULL'
		});
		expect(() => index(['local_vec'], { annQuantization: 'dense' })).toThrow(
			'annQuantization requires ann: true'
		);
	});

	it('index factory accepts swappable ANN algorithm and product quantization', () => {
		const diskann = index(['local_vec'], {
			ann: true,
			annAlgorithm: 'diskann',
			annQuantization: 'dense',
			annDiskannR: 128,
			annDiskannL: 256,
			annDiskannBeamWidth: 4,
			annDiskannAlpha: 130
		});
		expect(diskann).toMatchObject({
			annAlgorithm: 'diskann',
			annQuantization: 'dense',
			annDiskannR: 128,
			annDiskannL: 256,
			annDiskannBeamWidth: 4,
			annDiskannAlpha: 130
		});
		// Omitted tunables are skipped (undefined), mirroring the skip-if-None
		// pattern in the Python surface.
		expect(diskann.annIvfNlist).toBeUndefined();
		expect(diskann.annPqSeed).toBeUndefined();

		const ivf = index(['local_vec'], {
			ann: true,
			annAlgorithm: 'ivf',
			annQuantization: 'dense',
			annIvfNlist: 512,
			annIvfNprobe: 16,
			annIvfTrainingSamples: 20_000
		});
		expect(ivf).toMatchObject({
			annAlgorithm: 'ivf',
			annIvfNlist: 512,
			annIvfNprobe: 16,
			annIvfTrainingSamples: 20_000
		});

		const pq = index(['local_vec'], {
			ann: true,
			annQuantization: 'product',
			annPqNumSubvectors: 32,
			annPqBits: 8,
			annPqTrainingSamples: 10_000,
			annPqSeed: 42,
			annPqRerankFactor: 3
		});
		expect(pq).toMatchObject({
			annQuantization: 'product',
			annPqNumSubvectors: 32,
			annPqBits: 8,
			annPqTrainingSamples: 10_000,
			annPqSeed: 42,
			annPqRerankFactor: 3
		});

		// hnsw remains the implicit default — annAlgorithm is undefined when
		// the caller does not request a specific algorithm.
		expect(index(['local_vec'], { ann: true }).annAlgorithm).toBeUndefined();

		// product quantization requires num_subvectors to be supplied.
		expect(() => index(['local_vec'], { ann: true, annQuantization: 'product' })).toThrow(
			'annPqNumSubvectors'
		);
		// ANN-specific tunables require `ann: true`.
		expect(() => index(['local_vec'], { annAlgorithm: 'diskann' })).toThrow(
			'annAlgorithm requires ann: true'
		);
		expect(() => index(['local_vec'], { annDiskannR: 128 })).toThrow(
			'annDiskannR requires ann: true'
		);
	});
});
