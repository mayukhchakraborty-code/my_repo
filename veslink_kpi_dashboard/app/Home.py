import streamlit as st
import os
import sys

module_dirctory = os.path.abspath(os.path.join(os.path.dirname(__file__), os.pardir))
parent_dirctory = os.path.abspath(os.path.join(module_dirctory, os.pardir))
if parent_dirctory not in sys.path:
    sys.path.append(parent_dirctory)

st.set_page_config(page_title="Veson Outbound Mapper", layout="wide")


def main():
    st.title("Veson Outbound Mapper")
    st.caption("Dashboard for managing Veslink outbound report transformations.")
    if "shared" not in st.session_state:
        st.session_state["shared"] = True


if __name__ == "__main__":
    main()
