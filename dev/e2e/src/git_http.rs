//! Pushes through the front door, past the stub application.
//!
//! Plain clone, fetch and push through one node are in `tests/basic.rs` and
//! `tests/features.rs`. These need what the application answers for a URL.

#[cfg(test)]
mod push {
    use crate::support::{Stack, git};

    /// The path the stub application resolves to a test's one repository.
    const PATH: &str = "anything";

    /// An empty repository with nothing seeded into it.
    ///
    /// The key comes back so a test can name the repository to the stub
    /// under another path.
    async fn front_door_only() -> (tempfile::TempDir, Stack, String) {
        let stack = Stack::start().await;
        let key = stack.create(PATH).await;
        (tempfile::tempdir().unwrap(), stack, key)
    }

    /// Git appends no suffix, so both spellings are URLs a client may send
    /// and both must reach the same repository behind one answer.
    ///
    /// The path holds a namespace, the shape a forge wants.
    #[tokio::test]
    async fn a_nested_path_is_served_with_and_without_dot_git() {
        let (tmp, stack, key) = front_door_only().await;
        let local = tmp.path().join("work");
        std::fs::create_dir_all(&local).unwrap();
        stack.repos.name("team/group/repo", &key);
        let dot_git = stack.url("team/group/repo");
        let url = dot_git.strip_suffix(".git").expect("a URL with the suffix");

        git(&["init", "-b", "main"], Some(&local)).await;
        std::fs::write(local.join("a.txt"), "hello\n").unwrap();
        git(&["add", "."], Some(&local)).await;
        git(&["commit", "-m", "first"], Some(&local)).await;
        git(&["push", url, "main"], Some(&local)).await;

        let refs = git(&["ls-remote", url], Some(&local)).await;
        let head = git(&["rev-parse", "HEAD"], Some(&local)).await;
        assert!(
            refs.contains(head.trim()),
            "pushed commit is not advertised:\n{refs}"
        );

        let back = tmp.path().join("clone");
        git(&["clone", &dot_git, back.to_str().unwrap()], None).await;
        assert_eq!(head, git(&["rev-parse", "HEAD"], Some(&back)).await);
    }
}
