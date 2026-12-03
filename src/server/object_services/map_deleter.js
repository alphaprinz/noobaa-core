/* Copyright (C) 2016 NooBaa */
'use strict';

/** @typedef {typeof import('../../sdk/nb')} nb */

const _ = require('lodash');

const dbg = require('../../util/debug_module')(__filename);
const config = require('../../../config');
const MDStore = require('./md_store').MDStore;
const server_rpc = require('../server_rpc');
const db_client = require('../../util/db_client');
const { get_all_chunks_blocks } = require('../../sdk/map_api_types');
const { get_all_chunk_parts } = require('../../sdk/map_api_types');
const block_store_client = require('../../agent/block_store_services/block_store_client');
/**
 *
 * delete_object_mappings
 * @param {nb.ObjectMD} obj
 */
async function delete_object_mappings(obj) {
    if (!obj || obj.delete_marker) return;
    // Soft-delete first. Chunk ids are read back from the deleted part rows,
    // which survive a crash or a failed chunk delete. The ref check runs after
    // this update commits, so a shared chunk stays until its last live part is gone.
    await Promise.all([
        MDStore.instance().delete_parts_of_object(obj),
        MDStore.instance().delete_multiparts_of_object(obj),
    ]);
    const chunk_ids = await MDStore.instance().find_deleted_parts_chunk_ids(obj);
    await stamp_chunks_if_unreferenced(chunk_ids);
}

/**
 * Soft-delete parts and unreferenced chunks only (no multiparts)
 * Used when clearing a temporary STANDARD restore copy so archive MPU multipart MD is preserved
 * It is similar to delete_object_mappings but without deleting multiparts
 * @param {nb.ObjectMD} obj
 */
async function delete_object_parts(obj) {
    if (!obj || obj.delete_marker) return;
    await MDStore.instance().delete_parts_of_object(obj);
    const chunk_ids = await MDStore.instance().find_deleted_parts_chunk_ids(obj);
    await stamp_chunks_if_unreferenced(chunk_ids);
}

/**
 * Soft-delete multipart MD only (no parts/chunks). Used for remote-archive
 * objects that never had a local restore copy (e.g. aborted archive MPU).
 * @param {nb.ObjectMD} obj
 */
async function delete_object_multiparts(obj) {
    if (!obj || obj.delete_marker) return;
    await MDStore.instance().delete_multiparts_of_object(obj);
}

/**
 * Delete local data mappings for LifecycleReclaimer paths:
 * expired restore copies, and unreclaimed transition source copies.
 * Removes parts/chunks and multiparts referenced by those parts.
 * Leaves MD-only archive multiparts untouched so deep-archive data remains addressable.
 * @param {nb.ObjectMD} obj
 */
async function delete_object_mappings_for_expired_restore_or_transition(obj) {
    if (!obj || obj.delete_marker) return;
    const parts = await MDStore.instance().find_all_parts_of_object(obj);
    // Only multiparts of parts that are still live. Parts already soft-deleted
    // by delete_object_parts keep their archive multipart MD, and MD-only
    // archive multiparts are not referenced by local parts.
    const multiparts = parts.filter(part => part.multipart).map(part => ({ _id: part.multipart }));
    await Promise.all([
        MDStore.instance().delete_parts_of_object(obj),
        multiparts.length && MDStore.instance().delete_multiparts(multiparts),
    ]);
    const chunk_ids = await MDStore.instance().find_deleted_parts_chunk_ids(obj);
    await stamp_chunks_if_unreferenced(chunk_ids);
}

/**
 * Release the mappings of a whole batch of objects, with a fixed number of
 * statements instead of one set per object. Same steps and same ordering as
 * delete_object_mappings, applied to every object at once:
 *   1. soft-delete all parts and multiparts of the batch, and commit;
 *   2. read the chunk ids back from those deleted part rows;
 *   3. keep the chunks that no live part references anymore;
 *   4. stamp those chunks pending_delete.
 * Steps 2-3 read committed state, so a chunk shared with an object outside the
 * batch stays untouched until its own last live part is gone.
 *
 * The chunks are not deleted here. ObjectsReclaimer's phase 5 sweep deletes them
 * once config.CHUNKS_DELETE_THRESHOLD has passed - see stamp_chunks_if_unreferenced.
 *
 * @param {nb.ID[]} obj_ids
 * @returns {Promise<{chunk_ids: nb.ID[], stamped_chunk_ids: nb.ID[]}>}
 */
async function delete_objects_mappings(obj_ids) {
    if (!obj_ids || !obj_ids.length) return { chunk_ids: [], stamped_chunk_ids: [] };
    await MDStore.instance().soft_delete_mappings_of_objects(obj_ids);
    const chunk_ids = await MDStore.instance().find_deleted_parts_chunk_ids_of_objects(obj_ids);
    const stamped_chunk_ids = await stamp_chunks_if_unreferenced(chunk_ids);
    return { chunk_ids, stamped_chunk_ids };
}

/**
 * Mark the chunks that no live part references anymore, so a later reclaimer
 * sweep can delete them.
 *
 * This used to delete the chunks and their blocks on the spot. It does not
 * anymore, because GetMapping can hand an existing chunk to an uploader as a
 * dedup target minutes before the matching part row is inserted: deleting on the
 * spot can drop the data out from under that upload. Stamping unsets dedup_key,
 * which hides the chunk from any new dedup lookup, and the sweep then rechecks
 * and deletes it once config.CHUNKS_DELETE_THRESHOLD has passed.
 *
 * @param {nb.ID[]} chunk_ids
 * @returns {Promise<nb.ID[]>} the chunk ids that were found unreferenced
 */
async function stamp_chunks_if_unreferenced(chunk_ids) {
    if (!chunk_ids || !chunk_ids.length) return [];
    dbg.log2('stamp_chunks_if_unreferenced: chunk_ids', chunk_ids);
    const unreferenced_chunk_ids = await MDStore.instance().find_parts_unreferenced_chunk_ids(chunk_ids);
    if (unreferenced_chunk_ids.length) {
        await MDStore.instance().stamp_chunks_pending_delete(unreferenced_chunk_ids);
    }
    return unreferenced_chunk_ids;
}

/**
 * For eviction in cache buckets we check if there are no parts left
 * and then we can delete the object. A new object md will be allocated
 * if the same object will be cached again later.
 *
 * @param  {nb.ObjectMD} object
 */
async function delete_object_if_no_parts(object) {
    if (!object) return;
    dbg.log1('delete_object_if_no_parts: object_ids', object);
    const has_parts = await MDStore.instance().has_any_parts_for_object(object);
    if (!has_parts) {
        await MDStore.instance().delete_object_by_id(object._id);
    }
}

/**
 * @param {nb.Chunk[]} chunks
 */
async function delete_chunks(chunks) {
    if (!chunks || !chunks.length) return;
    const blocks = get_all_chunks_blocks(chunks).filter(block => !block.to_db().deleted);
    const chunk_ids = chunks.map(chunk => chunk._id);
    dbg.log2('delete_chunks: chunks', chunk_ids);
    await Promise.all([
        MDStore.instance().delete_chunks_by_ids(chunk_ids),
        delete_blocks(blocks),
    ]);
}

/**
 * @param {nb.Block[]} blocks
 */
async function delete_blocks(blocks) {
    if (!blocks || !blocks.length) return;
    try {
        // Only mark blocks as deleted in the DB.
        // Actual deletion from agents/cloud is handled by agent_blocks_reclaimer in controlled batches.
        await MDStore.instance().delete_blocks_by_ids(db_client.instance().uniq_ids(blocks, '_id'));
    } catch (error) {
        dbg.error('delete_blocks has error:', error, 'for blocks:', blocks);
        throw error;
    }
}

/**
 * @param {nb.Chunk[]} chunks
 */
async function delete_parts_by_chunks(chunks) {
    if (!chunks || !chunks.length) return;
    const parts = get_all_chunk_parts(chunks).filter(part => !part.to_db().deleted);
    const part_ids = parts.map(part => part._id);
    dbg.log1('delete_parts: parts ', part_ids);
    await MDStore.instance().delete_parts_by_ids(part_ids);
}

/**
 * delete_blocks_from_nodes
 * send delete request for the deleted DataBlocks to the agents/cloud.
 * Blocks must already be prepared (node info populated) by the caller
 * (agent_blocks_reclaimer calls prepare_blocks_from_db before this).
 * @param {nb.Block[]} blocks
 */
async function delete_blocks_from_nodes(blocks) {
    if (!blocks || !blocks.length) return;
    try {
        const blocks_by_node = _.values(_.groupBy(blocks, block => String(block.node._id)));
        const succeeded_block_ids = await Promise.all(blocks_by_node.map(delete_blocks_from_node));
        const block_ids = _.flatten(succeeded_block_ids).map(block_id => db_client.instance().parse_object_id(block_id));
        await MDStore.instance().update_blocks_by_ids(block_ids, { reclaimed: new Date() });
    } catch (err) {
        dbg.warn('delete_blocks_from_nodes: Failed to mark blocks as reclaimed', err);
    }
}

/**
 * delete_blocks_from_node
 * Routes deletion through block_store_client which handles cloud pools
 * directly (S3/Azure/Google SDK) and FS pools via agent RPC.
 * @param {nb.Block[]} blocks
 */
async function delete_blocks_from_node(blocks) {
    if (!blocks || !blocks.length) return [];
    const node = blocks[0].node;
    const block_mds = blocks.map(block => block.to_block_md());
    if (!node.rpc_address) {
        dbg.warn('delete_blocks_from_node: no address for node', node._id, node.name,
            'block_mds', block_mds.length);
        return [];
    }
    dbg.log0('delete_blocks_from_node: node', node._id, node.rpc_address,
        'block_mds', block_mds.length);
    try {
        const res = await block_store_client.instance().delete_blocks(
            server_rpc.client,
            block_mds,
            { address: node.rpc_address, timeout: config.IO_DELETE_BLOCK_TIMEOUT }
        );
        if (res.failed_block_ids && res.failed_block_ids.length) {
            dbg.warn('delete_blocks_from_node: node', node._id, node.rpc_address,
                'failed_block_ids', res.failed_block_ids.length);
        }
        if (res.succeeded_block_ids && res.succeeded_block_ids.length) {
            dbg.log0('delete_blocks_from_node: node', node._id, node.rpc_address,
                'succeeded_block_ids', res.succeeded_block_ids.length);
        }
        return res.succeeded_block_ids || [];
    } catch (err) {
        dbg.warn('delete_blocks_from_node: ERROR node', node._id, node.rpc_address,
            'block_mds', block_mds.length, err);
        return [];
    }
}

// EXPORTS
exports.delete_object_mappings = delete_object_mappings;
exports.delete_objects_mappings = delete_objects_mappings;
exports.stamp_chunks_if_unreferenced = stamp_chunks_if_unreferenced;
exports.delete_object_parts = delete_object_parts;
exports.delete_object_multiparts = delete_object_multiparts;
exports.delete_object_mappings_for_expired_restore_or_transition = delete_object_mappings_for_expired_restore_or_transition;
exports.delete_object_if_no_parts = delete_object_if_no_parts;
exports.delete_chunks = delete_chunks;
exports.delete_blocks = delete_blocks;
exports.delete_parts_by_chunks = delete_parts_by_chunks;
exports.delete_blocks_from_nodes = delete_blocks_from_nodes;
