//! R67: an overwrite that committed but could not drop its scratch table is
//! recorded, never failed.

#[test]
fn a_left_scratch_table_is_noted_without_failing() {
    faucet_common_sql::overwrite::note_scratch_left(
        "postgres",
        "events__faucet_ovw",
        &"permission denied",
    );
}
