# Copyright 2026 CodeNotary, Inc. All rights reserved.

# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#       http://www.apache.org/licenses/LICENSE-2.0
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

import pytest

from immudb import exceptions
from immudb.embedded import store
from immudb.grpc import schema_pb2
from immudb.handler import verifiedtxbyid
from immudb.rootService import State
import immudb.schema as schema

TX_ID = 7


def entry(key):
    return schema_pb2.TxEntry(key=key, hValue=bytes([len(key)]) * 32, vLen=len(key))


def mktx(txid, ts, entries):
    stx = schema_pb2.Tx(header=schema_pb2.TxHeader(
        version=1, id=txid, prevAlh=bytes(32), ts=ts, nentries=len(entries),
        blTxId=0, blRoot=bytes(32)), entries=entries)
    stx.header.eH = schema.TxFromProto(stx).header.eh
    return stx


HONEST = [entry(b"\x00k1"), entry(b"\x00k22")]


class FakeRootService:
    def __init__(self):
        self.state = State(db="defaultdb", txId=1, txHash=bytes(32), publicKey=None, signature=None)

    def get(self):
        return self.state

    def set(self, state):
        self.state = state


class FakeService:
    def __init__(self, vtx):
        self.vtx = vtx

    def VerifiableTxById(self, request):
        return self.vtx


def vtx_with(tx, proven=None):
    proven = proven or mktx(TX_ID, 100, HONEST)
    return schema_pb2.VerifiableTx(tx=tx, dualProof=schema_pb2.DualProof(
        sourceTxHeader=proven.header, targetTxHeader=proven.header))


@pytest.fixture(autouse=True)
def accept_dual_proof(monkeypatch):
    monkeypatch.setattr(store, "VerifyDualProof", lambda *args: True)


def run(vtx):
    return verifiedtxbyid.call(FakeService(vtx), FakeRootService(), TX_ID)


def test_accepts_honest_tx():
    assert run(vtx_with(mktx(TX_ID, 100, HONEST))) == [b"k1", b"k22"]


@pytest.mark.parametrize("forged", [
    mktx(TX_ID, 100, [entry(b"\x00evil"), entry(b"\x00k22")]),
    mktx(TX_ID, 100, HONEST + [entry(b"\x00x")]),
    mktx(TX_ID, 101, HONEST),
])
def test_rejects_forged_tx(forged):
    with pytest.raises(exceptions.ErrCorruptedData):
        run(vtx_with(forged))


def test_rejects_entry_count_mismatch():
    stx = mktx(TX_ID, 100, HONEST)
    del stx.entries[1]
    with pytest.raises(exceptions.ErrCorruptedData):
        run(vtx_with(stx))


def test_rejects_other_tx_id():
    other = mktx(TX_ID + 1, 100, HONEST)
    with pytest.raises(exceptions.ErrCorruptedData):
        run(vtx_with(other, proven=other))


def test_rejects_v0_hvalue_shifted_into_key():
    honest = mktx(TX_ID, 100, HONEST)
    honest.header.version = 0
    honest.header.eH = schema.TxFromProto(honest).header.eh
    forged = schema_pb2.Tx()
    forged.CopyFrom(honest)
    e = forged.entries[0]
    e.key, e.hValue = e.key + e.hValue[:1], e.hValue[1:]
    assert schema.TxFromProto(forged).header.Alh() == schema.TxFromProto(honest).header.Alh()
    with pytest.raises(exceptions.ErrCorruptedData):
        run(vtx_with(forged, proven=honest))
