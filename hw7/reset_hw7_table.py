"""Delete only the HW7 answers table before a clean repeat run."""
from common import load_hw6_catalog


def main():
    catalog, lake = load_hw6_catalog()
    catalog.create_namespace_if_not_exists("hw7")
    if catalog.table_exists("hw7.answers"):
        catalog.purge_table("hw7.answers")
        print("Purged only hw7.answers.")
    else:
        print("hw7.answers does not exist yet.")
    print(f"HW6 Lake preserved: {lake}")


if __name__ == "__main__":
    main()
