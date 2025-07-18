use crate::cli::args::Version;
use crate::info::version_for_help;

pub fn main(_args: Version) -> ! {
    print!("{}", version_for_help());
    std::process::exit(0);
}