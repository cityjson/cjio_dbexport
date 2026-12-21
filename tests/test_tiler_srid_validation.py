# -*- coding: utf-8 -*-
"""Validate the SRID argument of the tile index helpers without a database."""
from types import SimpleNamespace

import pytest
from psycopg import sql

from cjio_dbexport import tiler


class DummyConn:
    def print_query(self, query):
        return str(query)

    def send_query(self, query):
        pass


def _tile_index():
    return SimpleNamespace(
        schema=sql.Identifier("temp"),
        table=sql.Identifier("tiles"),
        field=SimpleNamespace(
            pk=sql.Identifier("id"),
            geometry=sql.Identifier("geom"),
            geometry_sw_boundary=sql.Identifier("geom_sw"),
        ),
    )


@pytest.mark.parametrize("srid", [None, "", "   "])
def test_create_extent_table_rejects_missing_srid(srid):
    with pytest.raises(ValueError, match="SRID=.* is not valid"):
        tiler.create_extent_table(
            conn=DummyConn(), srid=srid, extent=sql.Identifier("temp", "extent")
        )


@pytest.mark.parametrize("srid", [None, "", "   "])
def test_create_tx_table_rejects_missing_srid(srid):
    with pytest.raises(ValueError, match="SRID=.* is not valid"):
        tiler.create_tx_table(conn=DummyConn(), tile_index=_tile_index(), srid=srid)
