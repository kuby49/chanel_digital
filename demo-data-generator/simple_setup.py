"""Initialize only the newly created demo assets, leaving native activity off."""

import simple_demo1
import simple_demo2
import simple_demo3


def initialize(context):
    for module in (simple_demo1, simple_demo2, simple_demo3):
        module.reset(context)
    print("Landing folders, dimensions, MLVs, Eventhouse mirroring and Copy table initialized.")
