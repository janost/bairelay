use crc32fast::Hasher;

pub(crate) fn calc_crc(payload: &[u8]) -> u32 {
	// Polynomial 0x04c11db7, initial value 0. crc32fast negates the initial value, hence 0xffffffff.
	let mut hasher = Hasher::new_with_initial(0xffffffff);
	hasher.update(payload);
	// Undoes the final xor of CRC-32/ISO-HDLC, which Bc does not have.
	hasher.finalize() ^ 0xffffffff_u32
}
