/* Copyright (C) 2016 NooBaa */
/* eslint max-lines-per-function: ["error", 1200] */
/* eslint-disable max-lines */
'use strict';

// setup coretest first to prepare the env
const coretest = require('../../utils/coretest/coretest');
coretest.setup();

const mocha = require('mocha');
const assert = require('assert');

const config = require('../../../../config');
const db_client = require('../../../util/db_client');
const MDStore = require('../../../server/object_services/md_store').MDStore;
const map_deleter = require('../../../server/object_services/map_deleter');
const { ObjectsReclaimer } = require('../../../server/bg_services/objects_reclaimer');

/**
 * Covers the batched object reclamation path:
 *   phases 1-4 - soft-delete a batch of objects' mappings and stamp the chunks
 *                that lost their last live part;
 *   phase 5    - delete the stamped chunks (and their blocks) once the grace
 *                period has passed, or hand them back if they were referenced
 *                again in the meantime;
 *   the matching guard on the upload side, so a chunk cannot be reclaimed out
 *   from under an upload that deduped against it.
 *
 * Most of it runs against a private set of tables so the assertions do not
 * depend on anything else in the database.
 */
mocha.describe('objects reclaimer - batch', function() {
    this.timeout(300000); // eslint-disable-line no-invalid-this

    const md_store = new MDStore(`_test_reclaim_batch_${Date.now().toString(36)}`);
    const system_id = md_store.make_md_id();
    const bucket_id = md_store.make_md_id();

    const ids = () => db_client.instance();

    /** a chunk with one frag, one block, and a digest so dedup_key can be restored */
    async function make_chunk({ dedup = true } = {}) {
        const frag_id = md_store.make_md_id();
        const digest = Buffer.from(`digest-${md_store.make_md_id()}`);
        const chunk = {
            _id: md_store.make_md_id(),
            system: system_id,
            bucket: bucket_id,
            size: 100,
            frag_size: 100,
            digest,
            frags: [{ _id: frag_id }],
            ...(dedup ? { dedup_key: digest } : {}),
        };
        await md_store.insert_chunks([chunk]);
        const block = {
            _id: md_store.make_md_id(),
            system: system_id,
            bucket: bucket_id,
            node: md_store.make_md_id(),
            chunk: chunk._id,
            frag: frag_id,
            size: 100,
        };
        await md_store.insert_blocks([block]);
        return { chunk, block, frag_id, digest };
    }

    async function make_object(key_suffix) {
        const obj = {
            _id: md_store.make_md_id(),
            system: system_id,
            bucket: bucket_id,
            key: `reclaim-${key_suffix}-${Date.now().toString(36)}`,
            create_time: new Date(),
            content_type: 'application/octet-stream',
            size: 100,
        };
        await md_store.insert_object(obj);
        return obj;
    }

    async function make_part(obj, chunk, { multipart } = {}) {
        const part = {
            _id: md_store.make_md_id(),
            system: system_id,
            bucket: bucket_id,
            obj: obj._id,
            chunk: chunk._id,
            start: 0,
            end: 100,
            seq: 0,
            ...(multipart ? { multipart: multipart._id } : {}),
        };
        await md_store.insert_parts([part]);
        return part;
    }

    async function make_multipart(obj) {
        const mpart = {
            _id: md_store.make_md_id(),
            system: system_id,
            bucket: bucket_id,
            obj: obj._id,
            num: 1,
            size: 100,
            md5_b64: 'abc',
            create_time: new Date(),
        };
        await md_store.insert_multipart(mpart);
        return mpart;
    }

    /** a whole object: object row + multipart + part + chunk + block */
    async function make_mapped_object(key_suffix) {
        const obj = await make_object(key_suffix);
        const { chunk, block } = await make_chunk();
        const mpart = await make_multipart(obj);
        const part = await make_part(obj, chunk, { multipart: mpart });
        return { obj, chunk, block, part, mpart };
    }

    async function get_chunk(chunk_id) {
        const [chunk] = await md_store.find_chunks_by_ids([chunk_id]);
        return chunk;
    }

    async function get_blocks(chunk_id) {
        return md_store.find_blocks_of_chunks([chunk_id]);
    }

    /** force a chunk's stamp into the past so the sweep considers it ripe */
    async function backdate_stamp(chunk_id, millis_ago) {
        await md_store.update_chunks_by_ids([chunk_id],
            { pending_delete: new Date(Date.now() - millis_ago) });
    }

    /**
     * Phases 1-4 over the private tables. map_deleter.delete_objects_mappings
     * does exactly this against the MDStore singleton; it gets its own test
     * below, where the singleton is the store under test.
     */
    async function reclaim_mappings(objs) {
        const obj_ids = objs.map(o => o._id);
        await md_store.soft_delete_mappings_of_objects(obj_ids);
        const chunk_ids = await md_store.find_deleted_parts_chunk_ids_of_objects(obj_ids);
        const stamped_chunk_ids = await md_store.find_parts_unreferenced_chunk_ids(chunk_ids);
        await md_store.stamp_chunks_pending_delete(stamped_chunk_ids);
        return { chunk_ids, stamped_chunk_ids };
    }

    mocha.before(function() {
        if (config.DB_TYPE !== 'postgres') this.skip(); // eslint-disable-line no-invalid-this
    });

    // ───────────────── phases 1-4: batch mapping delete ─────────────────

    mocha.describe('phases 1-4 - batch mapping delete', function() {

        mocha.it('soft-deletes parts and multiparts of the whole batch in one go', async function() {
            const batch = [];
            for (let i = 0; i < 5; ++i) batch.push(await make_mapped_object(`p1-${i}`));
            const untouched = await make_mapped_object('p1-untouched');

            await md_store.soft_delete_mappings_of_objects(batch.map(b => b.obj._id));

            for (const { obj, part } of batch) {
                const live_parts = await md_store.find_all_parts_of_object(obj);
                assert.strictEqual(live_parts.length, 0, `part of ${obj.key} should be soft-deleted`);
                const [part_row] = await md_store.find_parts_by_chunk_ids([part.chunk]);
                assert.ok(!part_row, 'no live part should remain for the chunk');
                const live_mparts = await md_store.find_all_multiparts_of_object(obj._id);
                assert.strictEqual(live_mparts.length, 0, `multipart of ${obj.key} should be soft-deleted`);
            }

            // an object outside the batch keeps everything
            const still_live = await md_store.find_all_parts_of_object(untouched.obj);
            assert.strictEqual(still_live.length, 1, 'object outside the batch must be untouched');
        });

        mocha.it('collects the chunk ids of the batch from the deleted part rows', async function() {
            const batch = [];
            for (let i = 0; i < 3; ++i) batch.push(await make_mapped_object(`p2-${i}`));
            const obj_ids = batch.map(b => b.obj._id);

            await md_store.soft_delete_mappings_of_objects(obj_ids);
            const chunk_ids = await md_store.find_deleted_parts_chunk_ids_of_objects(obj_ids);

            const expected = batch.map(b => String(b.chunk._id)).sort();
            assert.deepStrictEqual(chunk_ids.map(String).sort(), expected);
        });

        mocha.it('de-duplicates a chunk shared by two objects in the same batch', async function() {
            const { chunk } = await make_chunk();
            const obj_a = await make_object('p3-a');
            const obj_b = await make_object('p3-b');
            await make_part(obj_a, chunk);
            await make_part(obj_b, chunk);
            const obj_ids = [obj_a._id, obj_b._id];

            await md_store.soft_delete_mappings_of_objects(obj_ids);
            const chunk_ids = await md_store.find_deleted_parts_chunk_ids_of_objects(obj_ids);

            assert.deepStrictEqual(chunk_ids.map(String), [String(chunk._id)],
                'a shared chunk must appear once');
        });

        mocha.it('stamps the chunk instead of deleting it, and keeps the blocks readable', async function() {
            const { obj, chunk, block } = await make_mapped_object('p4-stamp');
            const before = await get_chunk(chunk._id);
            assert.ok(before.dedup_key, 'chunk starts out dedupable');

            await reclaim_mappings([obj]);

            const after = await get_chunk(chunk._id);
            assert.ok(after.pending_delete instanceof Date, 'chunk should be stamped pending_delete');
            assert.ok(!after.deleted, 'chunk must NOT be deleted yet');
            assert.ok(!after.dedup_key, 'dedup_key must be unset so no new upload can pick the chunk');

            const blocks = await get_blocks(chunk._id);
            assert.strictEqual(blocks.length, 1);
            assert.ok(!blocks[0].deleted, 'blocks stay live until the chunk is actually deleted');
            assert.strictEqual(String(blocks[0]._id), String(block._id));
        });

        mocha.it('does not stamp a chunk that another live object still references', async function() {
            const { chunk } = await make_chunk();
            const reclaimed_obj = await make_object('p5-gone');
            const keeper_obj = await make_object('p5-keeper');
            await make_part(reclaimed_obj, chunk);
            await make_part(keeper_obj, chunk);

            const { stamped_chunk_ids } = await reclaim_mappings([reclaimed_obj]);

            assert.deepStrictEqual(stamped_chunk_ids.map(String), [],
                'a chunk with a live part must not be stamped');
            const after = await get_chunk(chunk._id);
            assert.ok(!after.pending_delete, 'shared chunk must stay unstamped');
            assert.ok(after.dedup_key, 'shared chunk must stay dedupable');
        });

        mocha.it('stamps the shared chunk once the last referencing object goes', async function() {
            const { chunk } = await make_chunk();
            const obj_a = await make_object('p6-a');
            const obj_b = await make_object('p6-b');
            await make_part(obj_a, chunk);
            await make_part(obj_b, chunk);

            await reclaim_mappings([obj_a]);
            assert.ok(!(await get_chunk(chunk._id)).pending_delete);

            await reclaim_mappings([obj_b]);
            assert.ok((await get_chunk(chunk._id)).pending_delete,
                'chunk is stamped once its last live part is gone');
        });

        mocha.it('is idempotent - re-running the batch does not push the stamp forward', async function() {
            const { obj, chunk } = await make_mapped_object('p7-idem');

            await reclaim_mappings([obj]);
            const first_stamp = (await get_chunk(chunk._id)).pending_delete;
            assert.ok(first_stamp);

            await reclaim_mappings([obj]);
            const second_stamp = (await get_chunk(chunk._id)).pending_delete;

            assert.strictEqual(second_stamp.getTime(), first_stamp.getTime(),
                're-stamping would reset the grace period and starve the chunk out of the sweep');
        });

        mocha.it('soft_delete_multiparts_of_objects clears multiparts and leaves parts alone', async function() {
            const { obj, part } = await make_mapped_object('p8-mp-only');

            await md_store.soft_delete_multiparts_of_objects([obj._id]);

            const live_mparts = await md_store.find_all_multiparts_of_object(obj._id);
            assert.strictEqual(live_mparts.length, 0, 'multipart should be soft-deleted');
            const live_parts = await md_store.find_all_parts_of_object(obj);
            assert.strictEqual(live_parts.length, 1, 'parts must be untouched');
            assert.strictEqual(String(live_parts[0]._id), String(part._id));
        });

        mocha.it('handles an empty batch without touching the database', async function() {
            const res = await map_deleter.delete_objects_mappings([]);
            assert.deepStrictEqual(res, { chunk_ids: [], stamped_chunk_ids: [] });
            await md_store.soft_delete_mappings_of_objects([]);
            await md_store.soft_delete_multiparts_of_objects([]);
            await md_store.stamp_chunks_pending_delete([]);
        });
    });

    // ───────────────── phase 5: the chunk sweep ─────────────────

    mocha.describe('phase 5 - chunk sweep', function() {

        mocha.it('returns stamped chunks oldest first and skips deleted ones', async function() {
            const older = await make_chunk();
            const newer = await make_chunk();
            const deleted = await make_chunk();
            await md_store.stamp_chunks_pending_delete([older.chunk._id, newer.chunk._id, deleted.chunk._id]);
            await backdate_stamp(older.chunk._id, 60 * 60 * 1000);
            await backdate_stamp(newer.chunk._id, 60 * 1000);
            await md_store.delete_chunks_by_ids([deleted.chunk._id]);

            const pending = await md_store.find_chunks_pending_delete(1000);
            const mine = pending.filter(c =>
                [older.chunk._id, newer.chunk._id, deleted.chunk._id].some(id => String(id) === String(c._id)));

            assert.deepStrictEqual(mine.map(c => String(c._id)),
                [String(older.chunk._id), String(newer.chunk._id)],
                'oldest stamp first, and a chunk already deleted is out of the pending set');
        });

        mocha.it('deletes the chunk and its blocks together', async function() {
            const { chunk, block } = await make_chunk();
            await md_store.stamp_chunks_pending_delete([chunk._id]);

            const res = await md_store.sweep_pending_delete_chunks({ delete_chunk_ids: [chunk._id] });

            assert.strictEqual(res.chunks, 1);
            assert.strictEqual(res.blocks, 1);
            const after = await get_chunk(chunk._id);
            assert.ok(after.deleted, 'chunk should be soft-deleted');
            assert.ok(!after.pending_delete, 'the stamp must be cleared with the delete');
            const blocks = await get_blocks(chunk._id);
            assert.ok(blocks[0].deleted, 'blocks of a deleted chunk must be soft-deleted');
            assert.strictEqual(String(blocks[0]._id), String(block._id));
        });

        mocha.it('leaves a chunk whose stamp was cleared, and keeps its blocks', async function() {
            // This is the dedup race: an upload cleared the stamp between the
            // sweep picking the chunk and the sweep's delete running.
            const { chunk } = await make_chunk();
            await md_store.stamp_chunks_pending_delete([chunk._id]);
            await md_store.update_chunks_by_ids([chunk._id], undefined, { pending_delete: true });

            const res = await md_store.sweep_pending_delete_chunks({ delete_chunk_ids: [chunk._id] });

            assert.strictEqual(res.chunks, 0, 'an unstamped chunk must not be deleted');
            assert.strictEqual(res.blocks, 0, 'and its blocks must not be touched');
            const after = await get_chunk(chunk._id);
            assert.ok(!after.deleted);
            const blocks = await get_blocks(chunk._id);
            assert.ok(!blocks[0].deleted, 'the data of a resurrected chunk stays readable');
        });

        mocha.it('unstamps a chunk that was referenced again, restoring dedup_key', async function() {
            const { chunk, digest } = await make_chunk();
            await md_store.stamp_chunks_pending_delete([chunk._id]);
            const stamped = await get_chunk(chunk._id);
            assert.ok(!stamped.dedup_key, 'stamping removed dedup_key');

            const res = await md_store.sweep_pending_delete_chunks({ unstamp_chunk_ids: [chunk._id] });

            assert.strictEqual(res.unstamped, 1);
            const after = await get_chunk(chunk._id);
            assert.ok(!after.pending_delete, 'chunk must leave the pending set');
            assert.ok(!after.deleted);
            assert.ok(after.dedup_key, 'dedup_key must come back so the chunk can dedup again');
            assert.strictEqual(after.dedup_key.toString('base64'), digest.toString('base64'));

            const pending = await md_store.find_chunks_pending_delete(1000);
            assert.ok(!pending.some(c => String(c._id) === String(chunk._id)),
                'an unstamped chunk is not rescanned by later sweeps');
        });

        mocha.it('unstamps a chunk with no digest without inventing a dedup_key', async function() {
            const { chunk } = await make_chunk({ dedup: false });
            await md_store.update_chunks_by_ids([chunk._id], undefined, { digest: true });
            await md_store.stamp_chunks_pending_delete([chunk._id]);

            const res = await md_store.sweep_pending_delete_chunks({ unstamp_chunk_ids: [chunk._id] });

            assert.strictEqual(res.unstamped, 1);
            const after = await get_chunk(chunk._id);
            assert.ok(!after.pending_delete, 'chunk must still leave the pending set');
            assert.ok(!after.dedup_key, 'no digest means no dedup_key to restore');
        });

        mocha.it('does nothing when given nothing', async function() {
            const res = await md_store.sweep_pending_delete_chunks({});
            assert.deepStrictEqual(res, { chunks: 0, blocks: 0, unstamped: 0 });
        });
    });

    // ───────────────── the grace period ─────────────────

    mocha.describe('ObjectsReclaimer.sweep_pending_delete_chunks', function() {

        /** @type {InstanceType<typeof ObjectsReclaimer>} */
        let reclaimer;
        let saved_threshold;

        mocha.before(function() {
            reclaimer = new ObjectsReclaimer({ name: 'test_reclaimer_batch', client: undefined });
            saved_threshold = config.CHUNKS_DELETE_THRESHOLD;
        });

        mocha.afterEach(function() {
            config.CHUNKS_DELETE_THRESHOLD = saved_threshold;
        });

        // These run against the shared tables, since the reclaimer uses the
        // MDStore singleton. Assertions only ever look at ids created here.
        async function make_singleton_chunk() {
            const store = MDStore.instance();
            const frag_id = store.make_md_id();
            const digest = Buffer.from(`digest-${store.make_md_id()}`);
            const chunk = {
                _id: store.make_md_id(),
                system: system_id,
                bucket: bucket_id,
                size: 100,
                frag_size: 100,
                digest,
                dedup_key: digest,
                frags: [{ _id: frag_id }],
            };
            await store.insert_chunks([chunk]);
            await store.insert_blocks([{
                _id: store.make_md_id(),
                system: system_id,
                bucket: bucket_id,
                node: store.make_md_id(),
                chunk: chunk._id,
                frag: frag_id,
                size: 100,
            }]);
            return chunk;
        }

        async function make_singleton_object() {
            const store = MDStore.instance();
            const obj = {
                _id: store.make_md_id(),
                system: system_id,
                bucket: bucket_id,
                key: `reclaim-singleton-${Date.now().toString(36)}-${store.make_md_id()}`,
                create_time: new Date(),
                content_type: 'application/octet-stream',
                size: 100,
            };
            await store.insert_object(obj);
            return obj;
        }

        async function make_singleton_part(obj, chunk) {
            const store = MDStore.instance();
            await store.insert_parts([{
                _id: store.make_md_id(),
                system: system_id,
                bucket: bucket_id,
                obj: obj._id,
                chunk: chunk._id,
                start: 0,
                end: 100,
                seq: 0,
            }]);
        }

        // map_deleter runs against the MDStore singleton, so this is the one
        // place the phases 1-4 wiring is exercised end to end.
        mocha.it('map_deleter.delete_objects_mappings releases a batch and stamps its chunks', async function() {
            const store = MDStore.instance();
            const gone = [];
            for (let i = 0; i < 3; ++i) {
                const obj = await make_singleton_object();
                const chunk = await make_singleton_chunk();
                await make_singleton_part(obj, chunk);
                gone.push({ obj, chunk });
            }
            // one chunk stays referenced by an object that is not in the batch
            const keeper_obj = await make_singleton_object();
            const shared_chunk = await make_singleton_chunk();
            await make_singleton_part(keeper_obj, shared_chunk);
            const doomed_obj = await make_singleton_object();
            await make_singleton_part(doomed_obj, shared_chunk);

            const obj_ids = [...gone.map(g => g.obj._id), doomed_obj._id];
            const res = await map_deleter.delete_objects_mappings(obj_ids);

            assert.deepStrictEqual(
                res.stamped_chunk_ids.map(String).sort(),
                gone.map(g => String(g.chunk._id)).sort(),
                'only the chunks that lost their last live part are stamped');
            for (const { obj, chunk } of gone) {
                assert.strictEqual((await store.find_all_parts_of_object(obj)).length, 0);
                const [row] = await store.find_chunks_by_ids([chunk._id]);
                assert.ok(row.pending_delete && !row.deleted, 'queued for delete, not deleted');
            }
            const [shared_row] = await store.find_chunks_by_ids([shared_chunk._id]);
            assert.ok(!shared_row.pending_delete, 'the shared chunk is still in use');
        });

        mocha.it('does not delete a chunk that is still inside the grace period', async function() {
            const chunk = await make_singleton_chunk();
            await MDStore.instance().stamp_chunks_pending_delete([chunk._id]);
            config.CHUNKS_DELETE_THRESHOLD = 60 * 60 * 1000;

            await reclaimer.sweep_pending_delete_chunks();

            const [after] = await MDStore.instance().find_chunks_by_ids([chunk._id]);
            assert.ok(!after.deleted, 'a freshly stamped chunk must survive the sweep');
            assert.ok(after.pending_delete, 'and stay queued');
        });

        mocha.it('deletes a chunk once the grace period has passed', async function() {
            const chunk = await make_singleton_chunk();
            await MDStore.instance().stamp_chunks_pending_delete([chunk._id]);
            config.CHUNKS_DELETE_THRESHOLD = 0;

            const res = await reclaimer.sweep_pending_delete_chunks();

            assert.ok(!res.had_errors);
            assert.ok(res.had_work);
            const [after] = await MDStore.instance().find_chunks_by_ids([chunk._id]);
            assert.ok(after.deleted, 'the chunk should be deleted after the grace period');
            const blocks = await MDStore.instance().find_blocks_of_chunks([chunk._id]);
            assert.ok(blocks.every(b => b.deleted), 'its blocks should go with it');
        });

        mocha.it('keeps a ripe chunk that was referenced again, and unstamps it', async function() {
            const store = MDStore.instance();
            const chunk = await make_singleton_chunk();
            await store.stamp_chunks_pending_delete([chunk._id]);
            // an upload landed a part on the chunk while it was queued
            const obj = {
                _id: store.make_md_id(),
                system: system_id,
                bucket: bucket_id,
                key: `reclaim-resurrect-${Date.now().toString(36)}`,
                create_time: new Date(),
                content_type: 'application/octet-stream',
                size: 100,
            };
            await store.insert_object(obj);
            await store.insert_parts([{
                _id: store.make_md_id(),
                system: system_id,
                bucket: bucket_id,
                obj: obj._id,
                chunk: chunk._id,
                start: 0,
                end: 100,
                seq: 0,
            }]);
            config.CHUNKS_DELETE_THRESHOLD = 0;

            await reclaimer.sweep_pending_delete_chunks();

            const [after] = await store.find_chunks_by_ids([chunk._id]);
            assert.ok(!after.deleted, 'a chunk with a live part must never be deleted');
            assert.ok(!after.pending_delete, 'and must leave the pending set');
            assert.ok(after.dedup_key, 'and get its dedup_key back');
            const blocks = await store.find_blocks_of_chunks([chunk._id]);
            assert.ok(blocks.every(b => !b.deleted), 'its blocks stay live');
        });
    });

    // ───────────────── the upload-side guard ─────────────────

    mocha.describe('dedup guard on the upload path', function() {

        /** mimics PutMapping inserting parts that point at an existing chunk */
        async function insert_part_for_dup(obj, chunk) {
            return md_store.insert_mappings_in_transaction({
                parts: [{
                    _id: md_store.make_md_id(),
                    system: system_id,
                    bucket: bucket_id,
                    obj: obj._id,
                    chunk: chunk._id,
                    start: 0,
                    end: 100,
                    seq: 0,
                }],
                dup_chunk_ids: [chunk._id],
            });
        }

        mocha.it('lets a normal dedup through and leaves the chunk untouched', async function() {
            const { chunk } = await make_chunk();
            const obj = await make_object('dedup-ok');

            await insert_part_for_dup(obj, chunk);

            const live_parts = await md_store.find_all_parts_of_object(obj);
            assert.strictEqual(live_parts.length, 1, 'the part should be inserted');
            const after = await get_chunk(chunk._id);
            assert.ok(!after.pending_delete);
            assert.ok(after.dedup_key, 'an unstamped chunk is not rewritten by the guard');
        });

        mocha.it('clears the stamp when deduping against a queued chunk', async function() {
            const { chunk, digest } = await make_chunk();
            const obj = await make_object('dedup-stamped');
            await md_store.stamp_chunks_pending_delete([chunk._id]);

            await insert_part_for_dup(obj, chunk);

            const live_parts = await md_store.find_all_parts_of_object(obj);
            assert.strictEqual(live_parts.length, 1, 'the upload should still succeed');
            const after = await get_chunk(chunk._id);
            assert.ok(!after.pending_delete, 'the chunk must be taken off the delete queue');
            assert.ok(!after.deleted);
            assert.strictEqual(after.dedup_key.toString('base64'), digest.toString('base64'),
                'and become dedupable again');
        });

        mocha.it('rejects the upload when the dedup target was already deleted', async function() {
            const { chunk } = await make_chunk();
            const obj = await make_object('dedup-lost');
            await md_store.delete_chunks_by_ids([chunk._id]);

            await assert.rejects(
                insert_part_for_dup(obj, chunk),
                err => (/reclaimed while the upload was in flight/).test(err.message),
                'the upload must fail rather than point a live part at deleted data');

            const live_parts = await md_store.find_all_parts_of_object(obj);
            assert.strictEqual(live_parts.length, 0,
                'the whole transaction must roll back - no orphan part');
        });

        mocha.it('rejects when only one of several dedup targets is gone', async function() {
            const good = await make_chunk();
            const gone = await make_chunk();
            const obj = await make_object('dedup-partial');
            await md_store.delete_chunks_by_ids([gone.chunk._id]);

            await assert.rejects(md_store.insert_mappings_in_transaction({
                parts: [good.chunk, gone.chunk].map(chunk => ({
                    _id: md_store.make_md_id(),
                    system: system_id,
                    bucket: bucket_id,
                    obj: obj._id,
                    chunk: chunk._id,
                    start: 0,
                    end: 100,
                    seq: 0,
                })),
                dup_chunk_ids: [good.chunk._id, gone.chunk._id],
            }), /reclaimed while the upload was in flight/);

            const live_parts = await md_store.find_all_parts_of_object(obj);
            assert.strictEqual(live_parts.length, 0, 'no part of the batch may survive');
        });
    });

    // ───────────────── end to end ─────────────────

    mocha.describe('end to end', function() {

        mocha.it('releases a batch and leaves no leaked chunk or block behind', async function() {
            const batch = [];
            for (let i = 0; i < 10; ++i) batch.push(await make_mapped_object(`e2e-${i}`));
            // one chunk is shared with an object that stays alive
            const keeper = await make_object('e2e-keeper');
            await make_part(keeper, batch[0].chunk);

            const obj_ids = batch.map(b => b.obj._id);
            await reclaim_mappings(batch.map(b => b.obj));
            await md_store.update_objects_by_ids(obj_ids, { reclaimed: new Date() });

            // everything except the shared chunk is queued, nothing is deleted yet
            for (const { chunk } of batch.slice(1)) {
                const row = await get_chunk(chunk._id);
                assert.ok(row.pending_delete && !row.deleted, 'queued, not deleted');
            }
            const shared = await get_chunk(batch[0].chunk._id);
            assert.ok(!shared.pending_delete, 'the chunk the keeper still uses must not be queued');

            // the sweep finishes the job
            const pending = await md_store.find_chunks_pending_delete(1000);
            const my_chunk_ids = new Set(batch.map(b => String(b.chunk._id)));
            const ripe = pending.filter(c => my_chunk_ids.has(String(c._id))).map(c => c._id);
            const unreferenced = await md_store.find_parts_unreferenced_chunk_ids(ripe);
            const referenced = ids().obj_ids_difference(ripe, unreferenced);
            await md_store.sweep_pending_delete_chunks({
                delete_chunk_ids: unreferenced,
                unstamp_chunk_ids: referenced,
            });

            // invariants
            for (const { chunk, block } of batch.slice(1)) {
                const row = await get_chunk(chunk._id);
                assert.ok(row.deleted, `chunk of ${chunk._id} should be deleted`);
                const blocks = await get_blocks(chunk._id);
                assert.ok(blocks.every(b => b.deleted),
                    `no live block may remain under deleted chunk ${chunk._id} (block ${block._id})`);
            }
            const keeper_chunk = await get_chunk(batch[0].chunk._id);
            assert.ok(!keeper_chunk.deleted, 'the shared chunk survives');
            const keeper_blocks = await get_blocks(batch[0].chunk._id);
            assert.ok(keeper_blocks.every(b => !b.deleted), 'and keeps its blocks');

            const keeper_parts = await md_store.find_all_parts_of_object(keeper);
            assert.strictEqual(keeper_parts.length, 1, 'the surviving object keeps its mapping');
        });
    });
});
