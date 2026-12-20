from cjio_dbexport import utils


def test_polygon_to_ewkt_includes_interior_rings():
    exterior = [(0.0, 0.0), (4.0, 0.0), (4.0, 4.0), (0.0, 4.0), (0.0, 0.0)]
    hole = [(1.0, 1.0), (1.0, 2.0), (2.0, 2.0), (2.0, 1.0), (1.0, 1.0)]

    ewkt = utils.polygon_to_ewkt([exterior, hole], srid=7415)

    assert ewkt == (
        "SRID=7415;POLYGON("
        "(0.0 0.0,4.0 0.0,4.0 4.0,0.0 4.0,0.0 0.0),"
        "(1.0 1.0,1.0 2.0,2.0 2.0,2.0 1.0,1.0 1.0))"
    )
