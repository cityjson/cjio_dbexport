from cjio_dbexport import utils


def test_bbox_updates_both_axes_for_each_vertex():
    polygon = [[(0.0, 0.0), (10.0, 10.0), (4.0, -3.0), (4.0, 15.0)]]

    assert utils.bbox(polygon) == (0.0, -3.0, 10.0, 15.0)


def test_bbox_includes_interior_rings():
    polygon = [
        [(0.0, 0.0), (0.0, 10.0), (10.0, 10.0), (10.0, 0.0)],
        [(20.0, 20.0), (20.0, 30.0), (30.0, 30.0), (30.0, 20.0)],
    ]

    assert utils.bbox(polygon) == (0.0, 0.0, 30.0, 30.0)
